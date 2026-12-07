"""Critical Kafka + PostgreSQL + Redis durability tests for the GPS worker.

These tests need the Compose Kafka broker, a migrated PostgreSQL database and
Redis::

    docker compose up -d kafka postgres redis
    alembic upgrade head
    pytest -m kafka_postgres_redis

They prove the cross-component guarantees that mocks cannot: durable writes are
committed before offsets, PostgreSQL failures block the offset, Redis failures
after a durable commit are retried, and redelivery repairs the projection
without duplicating the row.
"""

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import uuid4

import pytest
import pytest_asyncio
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError
from pydantic import SecretStr
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.infrastructure.kafka import KafkaGpsEventPublisher
from app.infrastructure.redis import create_redis_client, ensure_redis_ready
from app.models import GpsTelemetry
from app.schemas.gps import GpsEvent
from app.services.gps_consumer import GpsConsumerService
from app.services.gps_telemetry import GpsTelemetryUnavailableError
from app.workers import gps_worker
from tests.integration.db_helpers import (
    create_vehicle_record,
    telemetry_count,
)

pytestmark = pytest.mark.kafka_postgres_redis

PARTITIONS = 1
RECORDED_AT = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def unique(prefix: str) -> str:
    """Return an isolated topic, group or key-prefix name."""
    return f"{prefix}.{uuid4().hex[:12]}"


def make_event(**overrides: object) -> GpsEvent:
    payload: dict[str, object] = {
        "event_id": uuid4(),
        "vehicle_id": uuid4(),
        "latitude": 52.52,
        "longitude": 13.405,
        "speed_kmph": 31.5,
        "heading": 87.5,
        "recorded_at": RECORDED_AT,
    }
    payload.update(overrides)
    return GpsEvent.model_validate(payload)


def worker_settings(
    *,
    topic: str,
    dlq_topic: str,
    group_id: str,
    prefix: str,
    max_attempts: int = 3,
    retry_delay_seconds: float = 0.01,
) -> Settings:
    """Build isolated worker settings without mutating the cached defaults."""
    return get_settings().model_copy(
        update={
            "kafka_gps_topic": topic,
            "kafka_gps_dlq_topic": dlq_topic,
            "kafka_consumer_group_id": group_id,
            "kafka_gps_partitions": PARTITIONS,
            "kafka_gps_replication_factor": 1,
            "kafka_consumer_poll_timeout_seconds": 0.2,
            "kafka_max_processing_attempts": max_attempts,
            "kafka_retry_delay_seconds": retry_delay_seconds,
            "redis_key_prefix": prefix,
        }
    )


async def publish_events(topic: str, events: list[GpsEvent]) -> None:
    """Publish through the existing GPS producer, waiting for acknowledgement."""
    settings = get_settings()
    publisher = KafkaGpsEventPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=topic,
        partitions=PARTITIONS,
        replication_factor=1,
        delivery_timeout_seconds=15.0,
    )
    try:
        await publisher.start()
        for event in events:
            await publisher.publish(event)
    finally:
        await publisher.close()


async def wait_until(
    predicate: Callable[[], bool],
    *,
    timeout_seconds: float = 30.0,
) -> None:
    """Poll a zero-argument predicate until it is true or fail the test."""
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition was not met before the timeout")
        await asyncio.sleep(0.05)


async def committed_offsets(group_id: str, topic: str) -> dict[int, int]:
    """Read committed offsets for the test topic (empty when none exist)."""
    settings = get_settings()
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap_servers)
    await admin.start()
    try:
        result = await admin.list_consumer_group_offsets(
            group_id,
            partitions=[TopicPartition(topic, partition) for partition in range(PARTITIONS)],
        )
    except KafkaError:
        return {}
    finally:
        await admin.close()
    return {
        partition.partition: offset.offset
        for partition, offset in result.items()
        if offset.offset >= 0
    }


async def consume_one(topic: str, *, timeout_seconds: float = 20.0) -> Any:
    """Return the first record on an isolated test topic."""
    settings = get_settings()
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=None,
    )
    await consumer.start()
    try:
        deadline = asyncio.get_running_loop().time() + timeout_seconds
        while asyncio.get_running_loop().time() < deadline:
            batches = await consumer.getmany(timeout_ms=500)
            for records in batches.values():
                if records:
                    return records[0]
    finally:
        await consumer.stop()
    raise AssertionError(f"no message was consumed from {topic}")


async def delete_topic(topic: str) -> None:
    """Best-effort cleanup of a per-test topic."""
    settings = get_settings()
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap_servers)
    try:
        await admin.start()
        with contextlib.suppress(KafkaError):
            await admin.delete_topics([topic])
    finally:
        await admin.close()


async def run_worker_until(
    settings: Settings,
    predicate: Callable[[GpsConsumerService], bool],
    *,
    timeout_seconds: float = 30.0,
) -> gps_worker.WorkerResources:
    """Run a real worker until ``predicate`` holds, then close its resources."""
    resources = gps_worker.build_worker(settings)
    stop_event = asyncio.Event()
    task: asyncio.Task[None] | None = None
    try:
        await resources.redis_client.start()
        await resources.dead_letters.start()
        await resources.consumer.start()
        task = asyncio.create_task(resources.consumer.run(stop_event))
        await wait_until(
            lambda: predicate(resources.service),
            timeout_seconds=timeout_seconds,
        )
        stop_event.set()
        await asyncio.wait_for(task, timeout=30.0)
        task = None
    finally:
        if task is not None:
            stop_event.set()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(task, timeout=30.0)
        await resources.consumer.stop()
        await resources.dead_letters.close()
        await resources.redis_client.close()
        await resources.engine.dispose()
    return resources


@pytest_asyncio.fixture
async def redis_client() -> AsyncIterator[Redis]:
    """Real Redis client; fails (does not skip) when Redis is unavailable."""
    client = create_redis_client(get_settings())
    await ensure_redis_ready(client)
    try:
        yield client
    finally:
        await client.aclose()


@pytest_asyncio.fixture
async def namespace(redis_client: Redis) -> AsyncIterator[str]:
    """Isolated key namespace, cleaned up even when a test fails."""
    prefix = unique("fleetpulse-test")
    try:
        yield prefix
    finally:
        keys = [key async for key in redis_client.scan_iter(match=f"{prefix}:*")]
        if keys:
            await redis_client.delete(*keys)


@pytest.mark.asyncio
async def test_redelivery_repairs_missing_redis_projection_without_duplicate_row(
    redis_client: Redis,
    namespace: str,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    topic = unique("gps.events.test")
    dlq_topic = unique("gps.events.dlq.test")
    group_id = unique("fleetpulse-gps-test")
    settings = worker_settings(
        topic=topic,
        dlq_topic=dlq_topic,
        group_id=group_id,
        prefix=namespace,
    )
    event = make_event(vehicle_id=await create_vehicle_record(db_session_factory))
    hash_key = f"{namespace}:live:location:{event.vehicle_id}"
    geo_key = f"{namespace}:live:geo"

    try:
        await publish_events(topic, [event])
        first = await run_worker_until(settings, lambda stats: stats.stats.processed >= 1)

        assert first.service.stats.telemetry_inserted == 1
        assert await telemetry_count(db_session_factory, event.event_id) == 1
        assert await cast(Awaitable[str | None], redis_client.hget(hash_key, "event_id")) == str(
            event.event_id
        )

        # Simulate a lost projection after the durable commit (for example an
        # operator flushing Redis). The row must remain and redelivery must
        # repair the live state.
        await redis_client.delete(hash_key, geo_key)
        await publish_events(topic, [event])
        second = await run_worker_until(settings, lambda stats: stats.stats.processed >= 1)

        assert second.service.stats.telemetry_duplicates == 1
        assert second.service.stats.telemetry_inserted == 0
        assert second.service.stats.applied == 1
        assert await telemetry_count(db_session_factory, event.event_id) == 1
        assert await cast(Awaitable[str | None], redis_client.hget(hash_key, "event_id")) == str(
            event.event_id
        )
        assert await committed_offsets(group_id, topic) == {0: 2}
    finally:
        await delete_topic(topic)
        await delete_topic(dlq_topic)


@pytest.mark.asyncio
async def test_postgres_failure_prevents_offset_commit_until_dlq_ack(
    redis_client: Redis,
    namespace: str,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    topic = unique("gps.events.test")
    dlq_topic = unique("gps.events.dlq.test")
    group_id = unique("fleetpulse-gps-test")
    settings = worker_settings(
        topic=topic,
        dlq_topic=dlq_topic,
        group_id=group_id,
        prefix=namespace,
        max_attempts=2,
    ).model_copy(
        update={
            "database_url": SecretStr("postgresql+asyncpg://fleetpulse@127.0.0.1:1/fleetpulse"),
            "db_connect_timeout_seconds": 0.2,
        }
    )
    event = make_event(vehicle_id=await create_vehicle_record(db_session_factory))
    hash_key = f"{namespace}:live:location:{event.vehicle_id}"

    try:
        await publish_events(topic, [event])
        resources = await run_worker_until(
            settings,
            lambda stats: stats.stats.quarantined >= 1,
        )

        assert resources.service.stats.telemetry_failures == 2
        assert resources.service.stats.telemetry_inserted == 0
        assert resources.service.stats.redis_failures == 0
        # The durable write never succeeded, so Redis is untouched and the
        # offset advances only after the DLQ acknowledged the payload.
        assert await cast(Awaitable[str | None], redis_client.hget(hash_key, "event_id")) is None
        assert await telemetry_count(db_session_factory, event.event_id) == 0
        assert await committed_offsets(group_id, topic) == {0: 1}

        record = await consume_one(dlq_topic)
        envelope = json.loads(record.value)
        assert envelope["original_offset"] == 0
        assert envelope["event_id"] == str(event.event_id)
        assert envelope["error"]["type"] == "postgres_error"
        assert "postgresql" not in envelope["error"]["message"]
    finally:
        await delete_topic(topic)
        await delete_topic(dlq_topic)


@pytest.mark.asyncio
async def test_postgres_failure_keeps_offset_uncommitted_during_retries(
    redis_client: Redis,
    namespace: str,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    topic = unique("gps.events.test")
    dlq_topic = unique("gps.events.dlq.test")
    group_id = unique("fleetpulse-gps-test")
    settings = worker_settings(
        topic=topic,
        dlq_topic=dlq_topic,
        group_id=group_id,
        prefix=namespace,
        max_attempts=2,
        retry_delay_seconds=3.0,
    )
    event = make_event(vehicle_id=await create_vehicle_record(db_session_factory))
    resources = gps_worker.build_worker(settings)

    attempts = 0
    retry_started = asyncio.Event()
    release = asyncio.Event()

    async def failing_persist(_event: GpsEvent) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            retry_started.set()
            await release.wait()
        raise GpsTelemetryUnavailableError("telemetry persistence is unavailable")

    monkeypatch.setattr(resources.telemetry, "persist", failing_persist)

    committed = asyncio.Event()
    original_commit = resources.consumer._commit

    async def observed_commit(topic_partition: TopicPartition, next_offset: int) -> None:
        await original_commit(topic_partition, next_offset)
        committed.set()

    monkeypatch.setattr(resources.consumer, "_commit", observed_commit)
    stop_event = asyncio.Event()
    task: asyncio.Task[None] | None = None

    try:
        await resources.redis_client.start()
        await resources.dead_letters.start()
        await resources.consumer.start()
        await publish_events(topic, [event])
        task = asyncio.create_task(resources.consumer.run(stop_event))

        # The first durable write failed; the second attempt is paused inside
        # the persistence call. The consumer cannot commit while it is paused,
        # so inspecting the broker here is deterministic.
        await asyncio.wait_for(retry_started.wait(), timeout=30.0)
        assert resources.service.stats.processed == 0
        assert resources.service.stats.telemetry_failures == 1
        assert not committed.is_set()
        assert await committed_offsets(group_id, topic) == {}
        assert await telemetry_count(db_session_factory, event.event_id) == 0

        release.set()
        await asyncio.wait_for(committed.wait(), timeout=30.0)
        stop_event.set()
        await asyncio.wait_for(task, timeout=30.0)
        task = None

        assert resources.service.stats.telemetry_failures == 2
        assert resources.service.stats.telemetry_inserted == 0
        assert resources.service.stats.redis_failures == 0
        assert resources.service.stats.quarantined == 1
        # The offset advances only after the DLQ acknowledged the original.
        assert await committed_offsets(group_id, topic) == {0: 1}
        assert await telemetry_count(db_session_factory, event.event_id) == 0
    finally:
        release.set()
        if task is not None:
            stop_event.set()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(task, timeout=30.0)
        await resources.consumer.stop()
        await resources.dead_letters.close()
        await resources.redis_client.close()
        await resources.engine.dispose()
        await delete_topic(topic)
        await delete_topic(dlq_topic)


@pytest.mark.asyncio
async def test_postgres_commit_precedes_offset_commit(
    redis_client: Redis,
    namespace: str,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    topic = unique("gps.events.test")
    dlq_topic = unique("gps.events.dlq.test")
    group_id = unique("fleetpulse-gps-test")
    settings = worker_settings(
        topic=topic,
        dlq_topic=dlq_topic,
        group_id=group_id,
        prefix=namespace,
    )
    event = make_event(vehicle_id=await create_vehicle_record(db_session_factory))
    resources = gps_worker.build_worker(settings)
    durable = asyncio.Event()
    release = asyncio.Event()
    original_persist = resources.telemetry.persist

    async def gated_persist(gps_event: GpsEvent) -> Any:
        outcome = await original_persist(gps_event)
        durable.set()
        await release.wait()
        return outcome

    monkeypatch.setattr(resources.telemetry, "persist", gated_persist)
    stop_event = asyncio.Event()
    task: asyncio.Task[None] | None = None

    try:
        await resources.redis_client.start()
        await resources.dead_letters.start()
        await resources.consumer.start()
        await publish_events(topic, [event])
        task = asyncio.create_task(resources.consumer.run(stop_event))

        await asyncio.wait_for(durable.wait(), timeout=20.0)
        # PostgreSQL has committed, but the handler is still inside the
        # processing call: the Kafka offset must not be committed yet.
        assert await telemetry_count(db_session_factory, event.event_id) == 1
        assert await committed_offsets(group_id, topic) == {}

        release.set()
        await wait_until(lambda: resources.service.stats.processed == 1)
        stop_event.set()
        await asyncio.wait_for(task, timeout=30.0)
        task = None

        assert await committed_offsets(group_id, topic) == {0: 1}
    finally:
        release.set()
        if task is not None:
            stop_event.set()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(task, timeout=30.0)
        await resources.consumer.stop()
        await resources.dead_letters.close()
        await resources.redis_client.close()
        await resources.engine.dispose()
        await delete_topic(topic)
        await delete_topic(dlq_topic)


@pytest.mark.asyncio
async def test_partition_order_is_preserved_in_postgres_and_redis(
    redis_client: Redis,
    namespace: str,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    topic = unique("gps.events.test")
    dlq_topic = unique("gps.events.dlq.test")
    group_id = unique("fleetpulse-gps-test")
    settings = worker_settings(
        topic=topic,
        dlq_topic=dlq_topic,
        group_id=group_id,
        prefix=namespace,
    )
    vehicle_id = await create_vehicle_record(db_session_factory)
    events = [
        make_event(
            vehicle_id=vehicle_id,
            recorded_at=RECORDED_AT + timedelta(seconds=offset),
            latitude=52.5 + offset / 1000,
        )
        for offset in range(3)
    ]

    try:
        await publish_events(topic, events)
        resources = await run_worker_until(
            settings,
            lambda stats: stats.stats.processed >= 3,
        )

        assert resources.service.stats.telemetry_inserted == 3
        assert resources.service.stats.applied == 3
        assert await committed_offsets(group_id, topic) == {0: 3}

        async with db_session_factory() as session:
            result = await session.execute(
                select(GpsTelemetry)
                .where(GpsTelemetry.vehicle_id == vehicle_id)
                .order_by(GpsTelemetry.recorded_at)
            )
            rows = list(result.scalars())
        assert [row.event_id for row in rows] == [event.event_id for event in events]

        fields = await cast(
            Awaitable[dict[str, str]],
            redis_client.hgetall(f"{namespace}:live:location:{vehicle_id}"),
        )
        assert fields["event_id"] == str(events[-1].event_id)
        assert float(fields["latitude"]) == pytest.approx(events[-1].latitude)
    finally:
        await delete_topic(topic)
        await delete_topic(dlq_topic)
