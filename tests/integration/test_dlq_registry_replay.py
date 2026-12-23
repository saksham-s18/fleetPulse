"""PostgreSQL integration tests for the durable DLQ registry and replay worker.

Every test owns rows under a unique consumer-group prefix; the fixture removes
them (and their cascading replay rows) afterwards. The transport is faked, so
these tests run with the broker disabled while still exercising real SQL
locking, leases, fencing and audit rows.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest
import pytest_asyncio
from pydantic import SecretStr
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.context import correlation_scope
from app.core.exceptions import ConflictError
from app.infrastructure.database import get_db_session
from app.infrastructure.kafka_consumer import KafkaDeadLetterPublisher
from app.infrastructure.kafka_dlq import ReplayReceipt
from app.main import create_app
from app.models import AuditEvent, DlqMessage, DlqReplay, User, UserRole
from app.models.enums import (
    DlqFailureCategory,
    DlqMessageStatus,
    DlqReplayStatus,
)
from app.observability.metrics import REGISTRY, render_metrics
from app.repositories.dlq import DlqLeaseLostError, DlqRepository
from app.schemas.dlq import (
    DlqMessageQuery,
    DlqReplayCreate,
    DlqReplayPlan,
    DlqReplayRead,
)
from app.security.context import actor_scope
from app.security.passwords import hash_password
from app.security.permissions import Role
from app.services.audit import AuditAction
from app.services.dlq_inspection import DlqInspectionService, publish_dlq_metrics
from app.services.dlq_registry import DlqMessageRegistry
from app.services.dlq_replay import DlqReplayService
from app.services.dlq_replay_runner import DlqReplayRunner
from app.services.gps_consumer import (
    DeadLetterPublishError,
    DeadLetterRecord,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

PASSWORD = "correct-horse-battery-staple"
JWT_SECRET = "integration-test-signing-secret-with-32-chars"
NOW = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)


def _payload(event_id: UUID | None = None, vehicle_id: UUID | None = None) -> bytes:
    document = {
        "event_id": str(event_id or uuid4()),
        "vehicle_id": str(vehicle_id or uuid4()),
        "latitude": 52.52,
        "longitude": 13.405,
        "speed_kmph": 42.0,
        "recorded_at": NOW.isoformat(),
    }
    return json.dumps(document).encode("utf-8")


def _record(
    *,
    offset: int,
    payload: bytes | None = None,
    key: bytes | None = None,
    event_id: UUID | None = None,
    error_type: str = "handler_error",
    error_message: str = "handler failed",
    attempts: int = 1,
) -> DeadLetterRecord:
    payload = payload if payload is not None else _payload()
    event = event_id or uuid4()
    if event_id is None and payload.startswith(b"{"):
        try:
            parsed = json.loads(payload)
        except ValueError:
            parsed = {}
        if isinstance(parsed, dict):
            try:
                event = UUID(str(parsed.get("event_id", event)))
            except ValueError:
                event = uuid4()
    return DeadLetterRecord(
        topic="gps.events",
        partition=0,
        offset=offset,
        timestamp_ms=1_700_000_000_000 + offset,
        key=key if key is not None else str(uuid4()).encode(),
        payload=payload,
        error_type=error_type,
        error_message=error_message,
        event_id=event,
        attempts=attempts,
    )


class FakeProducer:
    def __init__(self, **kwargs: object) -> None:
        del kwargs
        self.sent: list[dict[str, Any]] = []
        self.error: BaseException | None = None
        self.metadata: Any = SimpleNamespace(partition=1, offset=7, timestamp=1234)
        self.started = False
        self.stopped = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def send_and_wait(
        self,
        topic: str,
        *,
        value: bytes,
        key: bytes | None,
        headers: object = None,
    ) -> object:
        if self.error is not None:
            raise self.error
        self.sent.append({"topic": topic, "value": value, "key": key, "headers": headers})
        return self.metadata


class RecordingReplayPublisher:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.error: BaseException | None = None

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
        if self.error is not None:
            raise self.error
        self.calls.append(
            {
                "topic": topic,
                "key": key,
                "payload": payload,
                "correlation_id": correlation_id,
                "dlq_message_id": dlq_message_id,
                "replay_id": replay_id,
                "ingested_at": ingested_at,
            }
        )
        return ReplayReceipt(topic=topic, partition=0, offset=99, timestamp_ms=1)


@dataclass
class FixedVerifier:
    complete: bool = True

    def supports(self, message: DlqMessage) -> bool:
        return True

    async def is_complete(self, session: AsyncSession, message: DlqMessage) -> bool:
        del session, message
        return self.complete


@pytest_asyncio.fixture
async def dlq_group(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[str]:
    group = f"dlq-test-{uuid4().hex[:10]}-gps"
    try:
        yield group
    finally:
        async with db_session_factory() as session:
            await session.execute(delete(DlqMessage).where(DlqMessage.consumer_group == group))
            await session.commit()


async def _insert_message(
    factory: async_sessionmaker[AsyncSession],
    *,
    group: str,
    offset: int,
    payload: bytes | None = None,
    payload_stored: bool | None = None,
    status: DlqMessageStatus = DlqMessageStatus.REGISTERED,
    quarantined_at: datetime | None = None,
    vehicle_id: UUID | None = None,
    event_id: UUID | None = None,
    dlq_offset: int | None = None,
) -> DlqMessage:
    payload = payload if payload is not None else _payload()
    vehicle = vehicle_id or uuid4()
    message = DlqMessage(
        id=uuid4(),
        consumer="gps",
        consumer_group=group,
        original_topic="gps.events",
        original_partition=0,
        original_offset=offset,
        original_timestamp_ms=1_700_000_000_000 + offset,
        original_key=str(vehicle).encode(),
        dlq_topic="gps.events.dlq",
        dlq_partition=0,
        dlq_offset=dlq_offset,
        dlq_timestamp_ms=1,
        event_id=event_id,
        vehicle_id=vehicle,
        payload=payload if payload_stored is not False else None,
        payload_size=len(payload),
        payload_sha256="a" * 64,
        payload_stored=True if payload_stored is None else payload_stored,
        payload_purged_at=None,
        failure_category=DlqFailureCategory.HANDLER,
        error_type="handler_error",
        error_message="handler failed",
        status=status,
        replay_count=0,
        quarantined_at=quarantined_at or NOW,
        registered_at=NOW,
    )
    async with factory() as session:
        session.add(message)
        await session.commit()
        await session.refresh(message)
    return message


def _publisher(
    factory: async_sessionmaker[AsyncSession],
    *,
    group: str,
    max_payload_bytes: int = 262_144,
    registrar: object | None = None,
) -> tuple[KafkaDeadLetterPublisher, FakeProducer]:
    publisher = KafkaDeadLetterPublisher(
        bootstrap_servers="localhost:9092",
        topic="gps.events.dlq",
        partitions=3,
        replication_factor=1,
        delivery_timeout_seconds=1,
        registry=(
            DlqMessageRegistry(factory, max_payload_bytes=max_payload_bytes)
            if registrar is None
            else registrar  # type: ignore[arg-type]
        ),
        consumer_name="gps",
        consumer_group=group,
    )
    producer = publisher._producer
    assert isinstance(producer, FakeProducer)
    return publisher, producer


@pytest.fixture(autouse=True)
def _patch_kafka(monkeypatch: pytest.MonkeyPatch) -> None:
    async def ensure_topic(**kwargs: object) -> None:
        del kwargs

    monkeypatch.setattr("app.infrastructure.kafka_consumer.ensure_topic", ensure_topic)
    monkeypatch.setattr("app.infrastructure.kafka_consumer.AIOKafkaProducer", FakeProducer)


async def _messages(factory: async_sessionmaker[AsyncSession], group: str) -> list[DlqMessage]:
    async with factory() as session:
        rows = await session.execute(
            select(DlqMessage)
            .where(DlqMessage.consumer_group == group)
            .order_by(DlqMessage.original_offset)
        )
        return list(rows.scalars())


def _counter(name: str, consumer: str, stage: str) -> float:
    value = REGISTRY.get_sample_value(name, {"consumer": consumer, "stage": stage})
    return 0.0 if value is None else value


async def test_publisher_registers_before_ack_and_stores_coordinates(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    publisher, producer = _publisher(db_session_factory, group=dlq_group)
    event, vehicle = uuid4(), uuid4()
    record = _record(
        offset=10,
        payload=_payload(event, vehicle),
        key=str(vehicle).encode(),
        event_id=event,
    )

    await publisher.start()
    receipt = await publisher.publish(record)

    assert receipt is not None
    envelope = json.loads(producer.sent[0]["value"])
    assert record.payload is not None and record.key is not None
    assert envelope["payload"] == record.payload.decode("utf-8")
    assert envelope["payload_encoding"] == "utf-8"
    assert envelope["original_offset"] == 10
    assert envelope["original_key"] == record.key.decode("utf-8")
    rows = await _messages(db_session_factory, dlq_group)
    assert len(rows) == 1
    row = rows[0]
    assert row.status is DlqMessageStatus.REGISTERED
    assert (row.dlq_topic, row.dlq_partition, row.dlq_offset) == (
        "gps.events.dlq",
        1,
        7,
    )
    assert row.event_id == event and row.vehicle_id == vehicle
    assert row.payload == record.payload and row.payload_stored is True
    assert row.failure_category is DlqFailureCategory.HANDLER


async def test_duplicate_event_ids_from_distinct_records_stay_distinct(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    publisher, _ = _publisher(db_session_factory, group=dlq_group)
    event = uuid4()
    await publisher.start()

    await publisher.publish(_record(offset=1, event_id=event))
    await publisher.publish(_record(offset=2, event_id=event))

    rows = await _messages(db_session_factory, dlq_group)
    assert len(rows) == 2
    assert {row.original_offset for row in rows} == {1, 2}
    assert {row.event_id for row in rows} == {event}


async def test_retry_of_the_same_origin_updates_one_row(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    publisher, _ = _publisher(db_session_factory, group=dlq_group)
    record = _record(offset=5)
    await publisher.start()

    await publisher.publish(record)
    await publisher.publish(record)

    rows = await _messages(db_session_factory, dlq_group)
    assert len(rows) == 1
    assert rows[0].original_offset == 5


async def test_redelivery_records_failure_metadata_and_sanitizes_the_error(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    publisher, _ = _publisher(db_session_factory, group=dlq_group)
    record = _record(
        offset=6,
        error_message=(
            "could not write postgresql://loader:hunter2@db:5432/fleet"
            "?token=abc123 after 3 attempts"
        ),
    )
    await publisher.start()

    await publisher.publish(record)
    await publisher.publish(replace(record, attempts=4))

    rows = await _messages(db_session_factory, dlq_group)
    assert len(rows) == 1
    row = rows[0]
    assert row.attempts == 4
    assert row.failure_count == 2
    assert row.last_failure_at >= row.quarantined_at
    assert "hunter2" not in row.error_message
    assert "abc123" not in row.error_message
    assert "[redacted]" in row.error_message


async def test_oversized_payload_is_referenced_not_duplicated(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    publisher, _ = _publisher(db_session_factory, group=dlq_group, max_payload_bytes=8)
    await publisher.start()

    await publisher.publish(_record(offset=3, payload=_payload()))

    row = (await _messages(db_session_factory, dlq_group))[0]
    assert row.payload is None
    assert row.payload_stored is False
    assert row.payload_size > 8
    assert row.payload_sha256 is not None
    assert (row.dlq_topic, row.dlq_offset) == ("gps.events.dlq", 7)


async def test_registry_outage_does_not_block_quarantine_publication(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    class BrokenRegistrar:
        async def record_pending(self, *args: object, **kwargs: object) -> UUID:
            raise DeadLetterPublishError("registry down")

        async def record_published(self, *args: object, **kwargs: object) -> None:
            raise AssertionError("must not be called without a message id")

        async def record_failure(self, *args: object, **kwargs: object) -> None:
            raise AssertionError("must not be called")

    publisher, producer = _publisher(
        db_session_factory, group=dlq_group, registrar=BrokenRegistrar()
    )
    await publisher.start()
    before = _counter("fleetpulse_dlq_registry_degraded_total", "gps", "pending")

    receipt = await publisher.publish(_record(offset=4))

    assert receipt is not None
    assert len(producer.sent) == 1
    assert _counter("fleetpulse_dlq_registry_degraded_total", "gps", "pending") == before + 1


async def test_registry_coordinate_failure_after_ack_is_degraded(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    class HalfBrokenRegistrar:
        async def record_pending(self, *args: object, **kwargs: object) -> UUID:
            return uuid4()

        async def record_published(self, *args: object, **kwargs: object) -> None:
            raise DeadLetterPublishError("registry down")

        async def record_failure(self, *args: object, **kwargs: object) -> None:
            raise AssertionError("must not be called")

    publisher, producer = _publisher(
        db_session_factory, group=dlq_group, registrar=HalfBrokenRegistrar()
    )
    await publisher.start()
    before = _counter("fleetpulse_dlq_registry_degraded_total", "gps", "coordinates")

    receipt = await publisher.publish(_record(offset=5))

    assert receipt is not None
    assert len(producer.sent) == 1
    assert _counter("fleetpulse_dlq_registry_degraded_total", "gps", "coordinates") == before + 1


async def test_broker_failure_keeps_the_registry_row(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    publisher, producer = _publisher(db_session_factory, group=dlq_group)
    producer.error = OSError("timeout")
    await publisher.start()

    with pytest.raises(DeadLetterPublishError):
        await publisher.publish(_record(offset=9))

    rows = await _messages(db_session_factory, dlq_group)
    assert len(rows) == 1
    assert rows[0].dlq_topic is None


async def test_payload_read_is_audited_and_unavailable_payload_conflicts(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    message = await _insert_message(db_session_factory, group=dlq_group, offset=1)
    unavailable = await _insert_message(
        db_session_factory,
        group=dlq_group,
        offset=2,
        payload_stored=False,
        dlq_offset=None,
    )

    async with db_session_factory() as session:
        service = DlqInspectionService(session)
        result = await service.read_payload(message.id)
        assert result.source == "registry"
        assert result.encoding == "utf-8"
        with pytest.raises(ConflictError):
            await service.read_payload(unavailable.id)

    async with db_session_factory() as session:
        events = list(
            (
                await session.execute(
                    select(AuditEvent).where(AuditEvent.action == AuditAction.DLQ_PAYLOAD_INSPECT)
                )
            ).scalars()
        )
    assert {event.outcome for event in events} >= {"success", "unavailable"}


async def _replay_service(session: AsyncSession, max_attempts: int = 3) -> DlqReplayService:
    return DlqReplayService(
        session,
        inspection=DlqInspectionService(session),
        max_attempts=max_attempts,
    )


async def test_dry_run_does_not_create_a_replay(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    message = await _insert_message(db_session_factory, group=dlq_group, offset=1)

    async with db_session_factory() as session:
        plan = await (await _replay_service(session)).create(
            message.id, DlqReplayCreate(dry_run=True), header_idempotency_key=None
        )
        assert isinstance(plan, DlqReplayPlan)
        assert plan.eligible is True

    async with db_session_factory() as session:
        count = await session.scalar(
            select(func.count()).select_from(DlqReplay).where(DlqReplay.message_id == message.id)
        )
    assert count == 0


async def test_replay_request_is_idempotent_and_cancellable(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    message = await _insert_message(db_session_factory, group=dlq_group, offset=1)

    with actor_scope(user_id=None, label="operator@example.test"):
        async with db_session_factory() as session:
            service = await _replay_service(session)
            first = await service.create(
                message.id,
                DlqReplayCreate(confirm=True, reason="retry"),
                header_idempotency_key="key-12345678",
            )
            second = await service.create(
                message.id,
                DlqReplayCreate(confirm=True),
                header_idempotency_key="key-12345678",
            )
            assert isinstance(first, DlqReplayRead)
            assert isinstance(second, DlqReplayRead)
            assert first.id == second.id
            replay_id = first.id

            with pytest.raises(ConflictError):
                await service.create(
                    message.id,
                    DlqReplayCreate(confirm=True),
                    header_idempotency_key="other-12345678",
                )

            cancelled = await service.cancel(replay_id)
            assert cancelled.status is DlqReplayStatus.CANCELLED

    async with db_session_factory() as session:
        refreshed = await session.get(DlqMessage, message.id)
        assert refreshed is not None
        assert refreshed.status is DlqMessageStatus.REGISTERED
        audit = list(
            (
                await session.execute(
                    select(AuditEvent).where(
                        AuditEvent.action.in_(
                            [AuditAction.DLQ_REPLAY_REQUEST, AuditAction.DLQ_REPLAY_CANCEL]
                        )
                    )
                )
            ).scalars()
        )
    assert any(event.actor_label == "operator@example.test" for event in audit)


async def test_replay_request_persists_the_request_correlation_id(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    message = await _insert_message(db_session_factory, group=dlq_group, offset=2)

    with correlation_scope("replay-request-corr-1"):
        async with db_session_factory() as session:
            created = await (await _replay_service(session)).create(
                message.id,
                DlqReplayCreate(confirm=True, reason="trace me"),
                header_idempotency_key="corr-key-12345678",
            )
    assert isinstance(created, DlqReplayRead)
    assert created.correlation_id == "replay-request-corr-1"

    async with db_session_factory() as session:
        row = await session.get(DlqReplay, created.id)
        audit = await session.scalar(
            select(AuditEvent).where(
                AuditEvent.action == AuditAction.DLQ_REPLAY_REQUEST,
                AuditEvent.resource_id == str(message.id),
            )
        )
    assert row is not None and audit is not None
    assert row.correlation_id == "replay-request-corr-1"
    assert audit.correlation_id == "replay-request-corr-1"


async def test_discard_clears_payload_and_blocks_replay(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    message = await _insert_message(db_session_factory, group=dlq_group, offset=1)

    async with db_session_factory() as session:
        detail = await DlqInspectionService(session).discard(
            message.id, reason="malformed producer", actor_user_id=None
        )
        assert detail.status is DlqMessageStatus.DISCARDED
        assert detail.payload_stored is False
        assert detail.payload_purged_at is not None

        with pytest.raises(ConflictError):
            await (await _replay_service(session)).create(
                message.id,
                DlqReplayCreate(confirm=True),
                header_idempotency_key="key-discard-1",
            )


async def _requested_replay(
    factory: async_sessionmaker[AsyncSession],
    *,
    group: str,
    offset: int,
    payload: bytes | None = None,
    payload_stored: bool | None = None,
    cancel_requested: bool = False,
    status: DlqMessageStatus = DlqMessageStatus.REGISTERED,
    max_attempts: int = 3,
    vehicle_id: UUID | None = None,
    event_id: UUID | None = None,
    correlation_id: str | None = None,
) -> tuple[DlqMessage, DlqReplay]:
    """Insert a message and a queued replay, bypassing service-side validation.

    The worker must also cope with rows that were valid when requested but are
    no longer (discarded, payload purged) or were inserted by an older worker,
    so these tests seed the row directly instead of going through the API.
    """
    message = await _insert_message(
        factory,
        group=group,
        offset=offset,
        payload=payload,
        payload_stored=payload_stored,
        status=status,
        vehicle_id=vehicle_id,
        event_id=event_id,
    )
    replay = DlqReplay(
        id=uuid4(),
        message_id=message.id,
        idempotency_key=f"key-{uuid4().hex}",
        status=DlqReplayStatus.REQUESTED,
        target_topic=message.original_topic,
        partition_key=str(message.vehicle_id) if message.vehicle_id else None,
        payload_sha256=message.payload_sha256,
        correlation_id=correlation_id,
        max_attempts=max_attempts,
        cancel_requested=cancel_requested,
    )
    async with factory() as session:
        if status is not DlqMessageStatus.DISCARDED:
            await session.execute(
                update(DlqMessage)
                .where(DlqMessage.id == message.id)
                .values(status=DlqMessageStatus.REPLAY_REQUESTED)
            )
        session.add(replay)
        await session.commit()
        await session.refresh(replay)
    return message, replay


def _runner(
    factory: async_sessionmaker[AsyncSession],
    publisher: RecordingReplayPublisher,
    *,
    verifier: object | None = None,
    max_attempts: int = 3,
    should_stop: bool = False,
) -> DlqReplayRunner:
    return DlqReplayRunner(
        session_factory=factory,
        publisher=publisher,
        payload_reader=None,
        verifier=verifier,  # type: ignore[arg-type]
        worker_id="worker-1",
        lease_seconds=60,
        max_attempts=max_attempts,
        backoff_seconds=0,
        backoff_max_seconds=0,
        confirmation_interval_seconds=1,
        confirmation_timeout_seconds=30,
        retention_days=30,
        should_stop=lambda: should_stop,
        random_source=lambda: 0.5,
    )


async def test_worker_republishes_the_original_payload_with_vehicle_key(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    vehicle = uuid4()
    event = uuid4()
    payload = _payload(event, vehicle)
    message, replay = await _requested_replay(
        db_session_factory,
        group=dlq_group,
        offset=1,
        payload=payload,
        vehicle_id=vehicle,
        event_id=event,
    )
    publisher = RecordingReplayPublisher()

    assert await _runner(db_session_factory, publisher).run_next() is True

    assert publisher.calls == [
        {
            "topic": "gps.events",
            "key": str(vehicle).encode(),
            "payload": payload,
            "correlation_id": publisher.calls[0]["correlation_id"],
            # Lineage travels as headers, so a renewed failure links back.
            "dlq_message_id": message.id,
            "replay_id": replay.id,
            # No original ingestion time was registered (older row): the
            # trusted reference is the server-side first quarantine time.
            "ingested_at": message.quarantined_at,
        }
    ]
    assert publisher.calls[0]["correlation_id"]

    async with db_session_factory() as session:
        refreshed = await session.get(DlqReplay, replay.id)
        message_row = await session.get(DlqMessage, message.id)
    assert refreshed is not None and message_row is not None
    assert refreshed.status is DlqReplayStatus.PUBLISHED
    assert refreshed.published_at is not None and refreshed.finished_at is not None
    assert refreshed.attempts == 1
    assert message_row.status is DlqMessageStatus.REPLAYED
    assert message_row.replay_count == 1
    assert message_row.last_replayed_at is not None

    async with db_session_factory() as session:
        action = await session.scalar(
            select(AuditEvent.action).where(
                AuditEvent.resource_id == str(replay.id),
                AuditEvent.action == AuditAction.DLQ_REPLAY_PUBLISHED,
            )
        )
    assert action == AuditAction.DLQ_REPLAY_PUBLISHED


async def test_worker_rebinds_the_request_correlation_id(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    _message, replay = await _requested_replay(
        db_session_factory,
        group=dlq_group,
        offset=1,
        correlation_id="replay-request-corr-2",
    )
    publisher = RecordingReplayPublisher()

    await _runner(db_session_factory, publisher).run_next()

    assert publisher.calls[0]["correlation_id"] == "replay-request-corr-2"
    async with db_session_factory() as session:
        audit = await session.scalar(
            select(AuditEvent).where(
                AuditEvent.action == AuditAction.DLQ_REPLAY_PUBLISHED,
                AuditEvent.resource_id == str(replay.id),
            )
        )
    assert audit is not None
    assert audit.correlation_id == "replay-request-corr-2"


async def test_worker_marks_completed_when_downstream_verifier_agrees(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    _, replay = await _requested_replay(db_session_factory, group=dlq_group, offset=1)
    publisher = RecordingReplayPublisher()

    await _runner(db_session_factory, publisher, verifier=FixedVerifier(True)).run_next()

    async with db_session_factory() as session:
        refreshed = await session.get(DlqReplay, replay.id)
    assert refreshed is not None
    assert refreshed.status is DlqReplayStatus.COMPLETED
    assert refreshed.completed_at is not None


async def _due_for_confirmation(factory: async_sessionmaker[AsyncSession], replay_id: UUID) -> None:
    async with factory() as session:
        await session.execute(
            update(DlqReplay).where(DlqReplay.id == replay_id).values(not_before=func.now())
        )
        await session.commit()


async def test_requarantined_replay_fails_and_links_the_new_dlq_row(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    vehicle, event = uuid4(), uuid4()
    payload = _payload(event, vehicle)
    message, replay = await _requested_replay(
        db_session_factory,
        group=dlq_group,
        offset=1,
        payload=payload,
        vehicle_id=vehicle,
        event_id=event,
    )
    publisher = RecordingReplayPublisher()
    runner = _runner(db_session_factory, publisher, verifier=FixedVerifier(False))
    assert await runner.run_next() is True  # published, awaiting confirmation

    # The original consumer group fails on the replayed record (new offset) and
    # quarantines it again, copying the lineage headers into the record.
    dead_letters, _producer = _publisher(db_session_factory, group=dlq_group)
    await dead_letters.start()
    try:
        await dead_letters.publish(
            replace(
                _record(offset=500, payload=payload, event_id=event),
                replay_of_message_id=publisher.calls[0]["dlq_message_id"],
                replay_id=publisher.calls[0]["replay_id"],
                trace_parent="00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            )
        )
    finally:
        await dead_letters.close()

    await _due_for_confirmation(db_session_factory, replay.id)
    assert await runner.run_next() is True

    rows = {row.original_offset: row for row in await _messages(db_session_factory, dlq_group)}
    requarantined = rows[500]
    assert requarantined.id != message.id
    assert requarantined.replay_of_message_id == message.id
    assert requarantined.replay_id == replay.id
    assert requarantined.trace_parent is not None
    async with db_session_factory() as session:
        refreshed = await session.get(DlqReplay, replay.id)
        original = await session.get(DlqMessage, message.id)
    assert refreshed is not None and original is not None
    assert refreshed.status is DlqReplayStatus.FAILED
    assert refreshed.error_code == "requarantined"
    assert str(requarantined.id) in (refreshed.error_message or "")
    # Unresolved again: it stays visible and is never removed by retention.
    assert original.status is DlqMessageStatus.REPLAY_FAILED
    assert original.replay_count == 1


async def test_failure_in_another_consumer_group_does_not_fail_the_replay(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    message, replay = await _requested_replay(db_session_factory, group=dlq_group, offset=1)
    publisher = RecordingReplayPublisher()
    runner = _runner(db_session_factory, publisher, verifier=FixedVerifier(False))
    await runner.run_next()

    other_group = f"{dlq_group}-evaluation"
    dead_letters, _producer = _publisher(db_session_factory, group=other_group)
    await dead_letters.start()
    try:
        await dead_letters.publish(
            replace(_record(offset=600), replay_of_message_id=message.id, replay_id=replay.id)
        )
        await _due_for_confirmation(db_session_factory, replay.id)
        await runner.run_next()
        async with db_session_factory() as session:
            refreshed = await session.get(DlqReplay, replay.id)
        assert refreshed is not None
        # The replay fans out to every group; only the original group's failure
        # says that *this* replay failed.
        assert refreshed.status is DlqReplayStatus.PROCESSING
    finally:
        async with db_session_factory() as session:
            await session.execute(
                delete(DlqMessage).where(DlqMessage.consumer_group == other_group)
            )
            await session.commit()


async def test_lineage_to_a_removed_message_is_stored_as_null(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    """Retention may already have removed the original row: never lose the new one."""
    dead_letters, _producer = _publisher(db_session_factory, group=dlq_group)
    await dead_letters.start()
    try:
        await dead_letters.publish(
            replace(_record(offset=700), replay_of_message_id=uuid4(), replay_id=uuid4())
        )
    finally:
        await dead_letters.close()
    [row] = await _messages(db_session_factory, dlq_group)
    assert row.replay_of_message_id is None
    assert row.replay_id is None


async def test_transient_failure_is_retried_then_exhausted(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    _, replay = await _requested_replay(
        db_session_factory, group=dlq_group, offset=1, max_attempts=2
    )
    publisher = RecordingReplayPublisher()
    publisher.error = OSError("kafka timeout")
    runner = _runner(db_session_factory, publisher, max_attempts=2)

    await runner.run_next()

    async with db_session_factory() as session:
        first = await session.get(DlqReplay, replay.id)
    assert first is not None
    assert first.status is DlqReplayStatus.REQUESTED
    assert first.error_code == "publication_transient_failure"
    assert first.locked_by is None

    await runner.run_next()

    async with db_session_factory() as session:
        second = await session.get(DlqReplay, replay.id)
        message = await session.get(DlqMessage, replay.message_id)
    assert second is not None and message is not None
    assert second.status is DlqReplayStatus.FAILED
    assert second.attempts == 2
    assert second.error_code == "publication_attempts_exhausted"
    assert message.status is DlqMessageStatus.REPLAY_FAILED
    assert publisher.calls == []


async def test_discarded_message_fails_without_publication(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    _, replay = await _requested_replay(
        db_session_factory,
        group=dlq_group,
        offset=1,
        status=DlqMessageStatus.DISCARDED,
    )
    publisher = RecordingReplayPublisher()

    await _runner(db_session_factory, publisher).run_next()

    async with db_session_factory() as session:
        refreshed = await session.get(DlqReplay, replay.id)
    assert refreshed is not None
    assert refreshed.status is DlqReplayStatus.FAILED
    assert refreshed.error_code == "message_discarded"
    assert publisher.calls == []


async def test_missing_or_invalid_payload_fails_permanently(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    missing_message, _ = await _requested_replay(
        db_session_factory,
        group=dlq_group,
        offset=1,
        payload_stored=False,
    )
    invalid_message, _ = await _requested_replay(
        db_session_factory,
        group=dlq_group,
        offset=2,
        payload=b"not-json",
    )
    publisher = RecordingReplayPublisher()
    runner = _runner(db_session_factory, publisher)

    await runner.run_next()
    await runner.run_next()

    async with db_session_factory() as session:
        rows = list(
            (
                await session.execute(
                    select(DlqReplay).where(
                        DlqReplay.message_id.in_([missing_message.id, invalid_message.id])
                    )
                )
            ).scalars()
        )
    assert {row.error_code for row in rows} == {
        "payload_unavailable",
        "invalid_payload",
    }
    assert all(row.status is DlqReplayStatus.FAILED for row in rows)
    assert publisher.calls == []


async def test_cancellation_race_cancels_before_publication(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    _, replay = await _requested_replay(
        db_session_factory, group=dlq_group, offset=1, cancel_requested=True
    )
    publisher = RecordingReplayPublisher()

    await _runner(db_session_factory, publisher).run_next()

    async with db_session_factory() as session:
        refreshed = await session.get(DlqReplay, replay.id)
        message = await session.get(DlqMessage, replay.message_id)
    assert refreshed is not None and message is not None
    assert refreshed.status is DlqReplayStatus.CANCELLED
    assert message.status is DlqMessageStatus.REGISTERED
    assert publisher.calls == []


async def test_graceful_shutdown_defers_publication(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    _, replay = await _requested_replay(db_session_factory, group=dlq_group, offset=1)
    publisher = RecordingReplayPublisher()

    await _runner(db_session_factory, publisher, should_stop=True).run_next()

    async with db_session_factory() as session:
        refreshed = await session.get(DlqReplay, replay.id)
    assert refreshed is not None
    assert refreshed.status is DlqReplayStatus.REQUESTED
    assert refreshed.error_code == "worker_shutdown"
    assert publisher.calls == []


async def test_claim_publish_skips_locked_rows_and_fences_stale_workers(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    _, replay = await _requested_replay(db_session_factory, group=dlq_group, offset=1)

    first = db_session_factory()
    first_session: AsyncSession = first
    try:
        claimed = await DlqRepository(first_session).claim_publish("worker-a", 60)
        assert claimed is not None and claimed.id == replay.id

        async with db_session_factory() as second_session:
            takeover = await DlqRepository(second_session).claim_publish("worker-b", 60)
            assert takeover is None
        async with db_session_factory() as observer:
            visible = await observer.get(DlqReplay, replay.id)
        assert visible is not None
        assert visible.status is DlqReplayStatus.REQUESTED
        await first_session.commit()
    finally:
        await first_session.close()

    async with db_session_factory() as session:
        row = await session.get(DlqReplay, replay.id)
        assert row is not None
        assert row.status is DlqReplayStatus.PUBLISHING
        await session.execute(
            update(DlqReplay)
            .where(DlqReplay.id == replay.id)
            .values(lease_expires_at=datetime.now(UTC) - timedelta(seconds=5))
        )
        await session.commit()

    before_expirations = (
        REGISTRY.get_sample_value(
            "fleetpulse_dlq_replay_lease_expirations_total", {"phase": "publication"}
        )
        or 0.0
    )
    async with db_session_factory() as session:
        repo = DlqRepository(session)
        taken = await repo.claim_publish("worker-b", 60)
        assert taken is not None
        assert taken.locked_by == "worker-b"
        assert taken.attempts == 2
        await session.commit()
    after_expirations = REGISTRY.get_sample_value(
        "fleetpulse_dlq_replay_lease_expirations_total", {"phase": "publication"}
    )
    assert after_expirations == before_expirations + 1

    async with db_session_factory() as session:
        repo = DlqRepository(session)
        with pytest.raises(DlqLeaseLostError):
            await repo.heartbeat(
                replay.id,
                "worker-a",
                1,
                lease_seconds=60,
                allowed_statuses=(DlqReplayStatus.PUBLISHING,),
            )
        assert (
            await repo.mark_published(
                replay.id,
                "worker-a",
                1,
                status=DlqReplayStatus.PUBLISHED,
            )
            is False
        )


async def test_purge_expiry_keeps_metadata_and_protects_active_replays(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    old = datetime.now(UTC) - timedelta(days=90)
    expired = await _insert_message(
        db_session_factory, group=dlq_group, offset=1, quarantined_at=old
    )
    active = await _insert_message(
        db_session_factory, group=dlq_group, offset=2, quarantined_at=old
    )
    await _insert_message(
        db_session_factory,
        group=dlq_group,
        offset=3,
        quarantined_at=datetime.now(UTC),
    )
    async with db_session_factory() as session:
        session.add(
            DlqReplay(
                id=uuid4(),
                message_id=active.id,
                idempotency_key=f"key-{uuid4().hex}",
                status=DlqReplayStatus.REQUESTED,
                target_topic="gps.events",
                max_attempts=3,
            )
        )
        await session.commit()

    async with db_session_factory() as session:
        repo = DlqRepository(session)
        purged = await repo.purge_expired_payloads(
            older_than=datetime.now(UTC) - timedelta(days=30), limit=100
        )
        await session.commit()
    # Only the unprotected old row is purged; the active replay and the fresh
    # row are left untouched.
    assert purged >= 1

    async with db_session_factory() as session:
        expired_row = await session.get(DlqMessage, expired.id)
        active_row = await session.get(DlqMessage, active.id)
    assert expired_row is not None and active_row is not None
    assert expired_row.payload is None and expired_row.payload_stored is False
    assert expired_row.payload_purged_at is not None
    assert expired_row.payload_sha256 == "a" * 64
    assert active_row.payload is not None and active_row.payload_stored is True


async def test_inspection_filters_and_cursor_pagination(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    for offset in range(3):
        await _insert_message(
            db_session_factory,
            group=dlq_group,
            offset=offset,
            quarantined_at=NOW + timedelta(seconds=offset),
        )

    async with db_session_factory() as session:
        service = DlqInspectionService(session)
        first = await service.list_messages(DlqMessageQuery(group=dlq_group, limit=2))
        assert len(first.items) == 2 and first.has_more
        assert first.next_cursor is not None
        second = await service.list_messages(
            DlqMessageQuery(group=dlq_group, limit=2, cursor=first.next_cursor)
        )
        assert len(second.items) == 1 and not second.has_more
        replayed = await service.list_messages(
            DlqMessageQuery(group=dlq_group, status=DlqMessageStatus.REPLAYED)
        )
        assert replayed.items == []
        stats = await service.stats()
    assert stats.total >= 3
    assert stats.by_consumer["gps"] >= 3


async def test_metrics_refresh_uses_durable_state_without_identifier_labels(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    old = datetime.now(UTC) - timedelta(hours=3)
    message = await _insert_message(
        db_session_factory, group=dlq_group, offset=901, quarantined_at=old
    )
    await _requested_replay(db_session_factory, group=dlq_group, offset=902)

    async with db_session_factory() as session:
        await publish_dlq_metrics(session)

    age = REGISTRY.get_sample_value(
        "fleetpulse_dlq_oldest_message_age_seconds", {"consumer": "gps"}
    )
    assert age is not None and age >= (3 * 3600) - 60
    backlog = REGISTRY.get_sample_value(
        "fleetpulse_dlq_registry_messages",
        {"consumer": "gps", "status": DlqMessageStatus.REGISTERED.value},
    )
    assert backlog is not None and backlog >= 1
    queued = REGISTRY.get_sample_value(
        "fleetpulse_dlq_replay_jobs",
        {"status": DlqReplayStatus.REQUESTED.value},
    )
    assert queued is not None and queued >= 1
    # A drained state must go back to zero instead of keeping a stale gauge.
    drained = REGISTRY.get_sample_value(
        "fleetpulse_dlq_registry_messages",
        {"consumer": "gps", "status": DlqMessageStatus.REPLAYED.value},
    )
    assert drained == 0
    completed = REGISTRY.get_sample_value(
        "fleetpulse_dlq_replay_jobs",
        {"status": DlqReplayStatus.COMPLETED.value},
    )
    assert completed == 0

    text = render_metrics().decode()
    # Labels stay low-cardinality: no group name, message id or event id leaks.
    assert dlq_group not in text
    assert str(message.id) not in text


# ---------------------------------------------------------------------------
# API authorization regression
# ---------------------------------------------------------------------------


@dataclass
class ApiHarness:
    client: httpx.AsyncClient
    factory: async_sessionmaker[AsyncSession]
    prefix: str
    tokens: dict[Role, str]
    message_id: UUID


def _auth_settings() -> Settings:
    return get_settings().model_copy(
        update={
            "auth_enabled": True,
            "auth_jwt_secret": SecretStr(JWT_SECRET),
            "auth_login_rate_limit_enabled": False,
            "auth_allow_public_registration": False,
            "kafka_enabled": False,
        }
    )


async def _create_user(
    factory: async_sessionmaker[AsyncSession],
    *,
    email: str,
    role: Role,
) -> None:
    async with factory() as session:
        user = User(email=email, password_hash=hash_password(PASSWORD), is_active=True)
        user.roles.append(UserRole(role=role))
        session.add(user)
        await session.commit()


@pytest_asyncio.fixture
async def dlq_api(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[ApiHarness]:
    prefix = f"dlq-auth-{uuid4().hex[:8]}"
    app = create_app(_auth_settings())
    app.state.db_session_factory = db_session_factory

    async def session_override() -> AsyncIterator[AsyncSession]:
        async with db_session_factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = session_override
    message = await _insert_message(db_session_factory, group=f"{prefix}-gps", offset=1)
    roles = [Role.VIEWER, Role.ALERT_OPERATOR, Role.FLEET_ADMIN, Role.REPLAY_OPERATOR]
    tokens: dict[Role, str] = {}
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver")
    try:
        for role in roles:
            email = f"{prefix}-{role.value}@example.test"
            await _create_user(db_session_factory, email=email, role=role)
            response = await client.post(
                "/api/v1/auth/login", json={"email": email, "password": PASSWORD}
            )
            assert response.status_code == 200, response.text
            tokens[role] = str(response.json()["access_token"])
        yield ApiHarness(
            client=client,
            factory=db_session_factory,
            prefix=prefix,
            tokens=tokens,
            message_id=message.id,
        )
    finally:
        await client.aclose()
        async with db_session_factory() as session:
            await session.execute(
                delete(DlqMessage).where(DlqMessage.consumer_group == f"{prefix}-gps")
            )
            await session.execute(delete(User).where(User.email.like(f"{prefix}-%")))
            await session.commit()


def _bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


async def test_api_default_deny_and_role_matrix(dlq_api: ApiHarness) -> None:
    assert (await dlq_api.client.get("/api/v1/dlq/messages")).status_code == 401

    for role in (Role.VIEWER, Role.ALERT_OPERATOR):
        response = await dlq_api.client.get(
            "/api/v1/dlq/messages", headers=_bearer(dlq_api.tokens[role])
        )
        assert response.status_code == 403

    for role in (Role.FLEET_ADMIN, Role.REPLAY_OPERATOR):
        response = await dlq_api.client.get(
            "/api/v1/dlq/messages", headers=_bearer(dlq_api.tokens[role])
        )
        assert response.status_code == 200, response.text


async def test_api_payload_inspection_needs_the_dedicated_permission(
    dlq_api: ApiHarness,
) -> None:
    url = f"/api/v1/dlq/messages/{dlq_api.message_id}/payload"

    admin = await dlq_api.client.get(url, headers=_bearer(dlq_api.tokens[Role.FLEET_ADMIN]))
    assert admin.status_code == 403

    operator = await dlq_api.client.get(url, headers=_bearer(dlq_api.tokens[Role.REPLAY_OPERATOR]))
    assert operator.status_code == 200, operator.text
    assert operator.headers["content-type"].startswith("application/json")
    assert operator.json()["source"] == "registry"


async def test_api_replay_requires_confirmation_and_role(
    dlq_api: ApiHarness,
) -> None:
    url = f"/api/v1/dlq/messages/{dlq_api.message_id}/replay"

    admin = await dlq_api.client.post(
        url,
        headers={**_bearer(dlq_api.tokens[Role.FLEET_ADMIN]), "Idempotency-Key": "key-1-abcdefgh"},
        json={"confirm": True},
    )
    assert admin.status_code == 403

    unconfirmed = await dlq_api.client.post(
        url,
        headers={
            **_bearer(dlq_api.tokens[Role.REPLAY_OPERATOR]),
            "Idempotency-Key": "key-2-abcdefgh",
        },
        json={"confirm": False},
    )
    assert unconfirmed.status_code == 422

    dry_run = await dlq_api.client.post(
        url,
        headers=_bearer(dlq_api.tokens[Role.REPLAY_OPERATOR]),
        json={"dry_run": True},
    )
    assert dry_run.status_code == 200, dry_run.text
    assert dry_run.json()["dry_run"] is True

    accepted = await dlq_api.client.post(
        url,
        headers={
            **_bearer(dlq_api.tokens[Role.REPLAY_OPERATOR]),
            "Idempotency-Key": "key-3-abcdefgh",
        },
        json={"confirm": True},
    )
    assert accepted.status_code == 202, accepted.text
    replay_id = accepted.json()["id"]

    repeat = await dlq_api.client.post(
        url,
        headers={
            **_bearer(dlq_api.tokens[Role.REPLAY_OPERATOR]),
            "Idempotency-Key": "key-3-abcdefgh",
        },
        json={"confirm": True},
    )
    assert repeat.status_code == 202
    assert repeat.json()["id"] == replay_id

    cancel = await dlq_api.client.post(
        f"/api/v1/dlq/replays/{replay_id}/cancel",
        headers=_bearer(dlq_api.tokens[Role.REPLAY_OPERATOR]),
    )
    assert cancel.status_code == 200, cancel.text
    assert cancel.json()["status"] == "cancelled"


async def test_api_discard_requires_manage(dlq_api: ApiHarness) -> None:
    url = f"/api/v1/dlq/messages/{dlq_api.message_id}/discard"
    body = {"confirm": True, "reason": "test discard"}

    operator = await dlq_api.client.post(
        url, headers=_bearer(dlq_api.tokens[Role.REPLAY_OPERATOR]), json=body
    )
    assert operator.status_code == 403

    admin = await dlq_api.client.post(
        url, headers=_bearer(dlq_api.tokens[Role.FLEET_ADMIN]), json=body
    )
    assert admin.status_code == 200, admin.text
    assert admin.json()["status"] == "discarded"


# ---------------------------------------------------------------------------
# Event-time integrity (Milestone 1)
# ---------------------------------------------------------------------------
def _payload_at(recorded_at: datetime, *, speed: float = 42.0) -> bytes:
    document = json.loads(_payload())
    document["recorded_at"] = recorded_at.isoformat()
    document["speed_kmph"] = speed
    return json.dumps(document).encode("utf-8")


async def _replay_row(factory: async_sessionmaker[AsyncSession], replay_id: UUID) -> DlqReplay:
    async with factory() as session:
        row = await session.get(DlqReplay, replay_id)
    assert row is not None
    return row


async def test_replay_validates_against_the_original_receive_time_not_the_replay_time(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    """Two hours ahead of when it was received: still invalid days later."""
    # NOW + 2 h is already in the past for the real clock, so validating
    # against the replay time would wrongly accept it.
    _, replay = await _requested_replay(
        db_session_factory,
        group=dlq_group,
        offset=1,
        payload=_payload_at(NOW + timedelta(hours=2)),
    )
    publisher = RecordingReplayPublisher()

    await _runner(db_session_factory, publisher).run_next()

    row = await _replay_row(db_session_factory, replay.id)
    assert row.status is DlqReplayStatus.FAILED
    assert row.error_code == "invalid_event_time"
    assert publisher.calls == []


async def test_replay_uses_the_registered_ingestion_time_and_rejects_speed(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    ingested = NOW - timedelta(hours=1)
    future_message, future = await _requested_replay(
        db_session_factory, group=dlq_group, offset=1, payload=_payload_at(NOW)
    )
    fast_message, fast = await _requested_replay(
        db_session_factory,
        group=dlq_group,
        offset=2,
        payload=_payload_at(NOW - timedelta(hours=2), speed=400.5),
    )
    valid_message, valid = await _requested_replay(
        db_session_factory,
        group=dlq_group,
        offset=3,
        payload=_payload_at(ingested + timedelta(seconds=300)),
    )
    async with db_session_factory() as session:
        await session.execute(
            update(DlqMessage)
            .where(DlqMessage.id.in_([future_message.id, fast_message.id, valid_message.id]))
            .values(original_ingested_at=ingested)
        )
        await session.commit()
    publisher = RecordingReplayPublisher()
    runner = _runner(db_session_factory, publisher)

    for _ in range(3):
        await runner.run_next()

    assert (await _replay_row(db_session_factory, future.id)).error_code == "invalid_event_time"
    assert (await _replay_row(db_session_factory, fast.id)).error_code == "invalid_speed"
    assert (await _replay_row(db_session_factory, valid.id)).status is DlqReplayStatus.PUBLISHED
    # Only the boundary-valid event was republished, carrying the original
    # trusted ingestion time so the consumer validates it identically.
    assert [call["replay_id"] for call in publisher.calls] == [valid.id]
    assert publisher.calls[0]["ingested_at"] == ingested


async def test_registry_keeps_the_earliest_trusted_ingestion_time(
    db_session_factory: async_sessionmaker[AsyncSession], dlq_group: str
) -> None:
    publisher, _ = _publisher(db_session_factory, group=dlq_group)
    await publisher.start()
    first = replace(
        _record(offset=9, error_type="invalid_event_time"), ingested_at=NOW - timedelta(minutes=5)
    )

    await publisher.publish(first)
    await publisher.publish(replace(first, ingested_at=NOW))  # a later redelivery
    await publisher.publish(replace(first, ingested_at=None))  # an older producer

    [row] = await _messages(db_session_factory, dlq_group)
    assert row.original_ingested_at == NOW - timedelta(minutes=5)
    assert row.failure_category is DlqFailureCategory.SCHEMA_VALIDATION
    assert row.error_type == "invalid_event_time"
