"""End-to-end API → Kafka → worker → PostgreSQL + Redis smoke test.

Needs the Compose Kafka broker, a migrated PostgreSQL database and Redis::

    docker compose up -d kafka postgres redis
    alembic upgrade head
    pytest -m kafka_postgres_redis

The test posts a GPS event through the real FastAPI endpoint, consumes it with
the real standalone worker and verifies that the same ``event_id`` exists in
PostgreSQL and in the Redis live-location projection.
"""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import cast
from uuid import UUID, uuid4

import pytest
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError
from fastapi.testclient import TestClient
from redis.asyncio import Redis

from app.core.config import Settings, get_settings
from app.infrastructure.database import create_engine, create_session_factory
from app.infrastructure.redis import create_redis_client
from app.main import create_app
from app.models import GpsTelemetry
from app.workers import gps_worker
from tests.integration.helpers import create_vehicle

pytestmark = pytest.mark.kafka_postgres_redis


def unique(prefix: str) -> str:
    return f"{prefix}.{uuid4().hex[:12]}"


def smoke_settings() -> Settings:
    """Return settings that share one isolated topic, group and key namespace."""
    return get_settings().model_copy(
        update={
            "kafka_enabled": True,
            "redis_enabled": True,
            "kafka_gps_topic": unique("gps.events.smoke"),
            "kafka_gps_dlq_topic": unique("gps.events.smoke.dlq"),
            "kafka_consumer_group_id": unique("fleetpulse-gps-smoke"),
            "kafka_gps_partitions": 1,
            "kafka_gps_replication_factor": 1,
            "kafka_delivery_timeout_seconds": 15.0,
            "kafka_consumer_poll_timeout_seconds": 0.2,
            "kafka_max_processing_attempts": 3,
            "kafka_retry_delay_seconds": 0.01,
            "redis_key_prefix": unique("fleetpulse-smoke"),
        }
    )


async def wait_until(predicate: Callable[[], bool], *, timeout_seconds: float = 30.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition was not met before the timeout")
        await asyncio.sleep(0.05)


async def run_worker_and_verify(
    settings: Settings,
    event_id: UUID,
    vehicle_id: UUID,
) -> None:
    resources = gps_worker.build_worker(settings)
    stop_event = asyncio.Event()
    task: asyncio.Task[None] | None = None
    try:
        await resources.redis_client.start()
        await resources.dead_letters.start()
        await resources.consumer.start()
        task = asyncio.create_task(resources.consumer.run(stop_event))
        await wait_until(lambda: resources.service.stats.processed >= 1)
        stop_event.set()
        await asyncio.wait_for(task, timeout=30.0)
        task = None
        assert resources.service.stats.telemetry_inserted == 1
        assert resources.service.stats.applied == 1
    finally:
        if task is not None:
            stop_event.set()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(task, timeout=30.0)
        await resources.consumer.stop()
        await resources.dead_letters.close()
        await resources.redis_client.close()
        await resources.engine.dispose()

    engine = create_engine(get_settings())
    session_factory = create_session_factory(engine)
    try:
        async with session_factory() as session:
            row: GpsTelemetry | None = await session.get(GpsTelemetry, event_id)
        assert row is not None
        assert row.vehicle_id == vehicle_id
    finally:
        await engine.dispose()

    redis: Redis = create_redis_client(settings)
    try:
        fields = await cast(
            Awaitable[dict[str, str]],
            redis.hgetall(f"{settings.redis_key_prefix}:live:location:{vehicle_id}"),
        )
        assert fields["event_id"] == str(event_id)
    finally:
        await redis.aclose()


async def cleanup(settings: Settings) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_bootstrap_servers)
    try:
        await admin.start()
        for topic in (settings.kafka_gps_topic, settings.kafka_gps_dlq_topic):
            with contextlib.suppress(KafkaError):
                await admin.delete_topics([topic])
    finally:
        await admin.close()

    redis: Redis = create_redis_client(settings)
    try:
        keys = [key async for key in redis.scan_iter(match=f"{settings.redis_key_prefix}:*")]
        if keys:
            await redis.delete(*keys)
    finally:
        await redis.aclose()


def test_api_event_reaches_postgresql_and_redis() -> None:
    settings = smoke_settings()
    event_id = uuid4()
    app = create_app(settings)

    try:
        with TestClient(app) as client:
            vehicle = create_vehicle(client)
            vehicle_id = UUID(str(vehicle["id"]))
            payload = {
                "event_id": str(event_id),
                "vehicle_id": str(vehicle_id),
                "latitude": 52.52,
                "longitude": 13.405,
                "speed_kmph": 42.5,
                "heading": 90.0,
                "recorded_at": datetime(2026, 1, 1, 12, 0, tzinfo=UTC).isoformat(),
            }

            response = client.post("/api/v1/locations", json=payload)

            assert response.status_code == 202, response.text
            assert response.json()["event_id"] == str(event_id)
            assert response.json()["persisted"] is False
            asyncio.run(run_worker_and_verify(settings, event_id, vehicle_id))
    finally:
        asyncio.run(cleanup(settings))
