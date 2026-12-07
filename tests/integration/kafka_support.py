"""Kafka helpers for the evaluation-worker integration tests (real broker)."""

import asyncio
import contextlib
from collections.abc import Callable
from typing import Any
from uuid import uuid4

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.errors import KafkaError

from app.core.config import Settings, get_settings
from app.infrastructure.kafka import KafkaGpsEventPublisher, ensure_topic
from app.schemas.gps import GpsEvent
from app.services.gps_consumer import GpsConsumerService
from app.workers import evaluation_worker, gps_worker

PARTITIONS = 1


def unique(prefix: str) -> str:
    """Return an isolated topic, group or key-prefix name."""
    return f"{prefix}.{uuid4().hex[:12]}"


def evaluation_settings(
    *,
    topic: str,
    dlq_topic: str,
    group_id: str,
    max_attempts: int = 3,
    retry_delay_seconds: float = 0.01,
    **overrides: Any,
) -> Settings:
    """Isolated evaluation-worker settings (own topic, group and DLQ per test)."""
    update: dict[str, Any] = {
        "kafka_gps_topic": topic,
        "kafka_evaluation_dlq_topic": dlq_topic,
        "kafka_evaluation_consumer_group_id": group_id,
        "kafka_gps_partitions": PARTITIONS,
        "kafka_gps_replication_factor": 1,
        "kafka_consumer_poll_timeout_seconds": 0.2,
        "kafka_max_processing_attempts": max_attempts,
        "kafka_retry_delay_seconds": retry_delay_seconds,
        # Definitions must be visible immediately and every event decides alone.
        "evaluation_cache_ttl_seconds": 0.0,
        "route_deviation_min_consecutive_events": 1,
    }
    update.update(overrides)
    return get_settings().model_copy(update=update)


async def publish_events(topic: str, events: list[GpsEvent]) -> None:
    """Publish through the production producer, waiting for acknowledgement."""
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


async def publish_raw(topic: str, value: bytes, *, key: bytes | None = None) -> None:
    """Publish arbitrary bytes (to exercise the quarantine path)."""
    bootstrap_servers = get_settings().kafka_bootstrap_servers
    # Broker auto-creation is disabled, so the topic has to exist first.
    await ensure_topic(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        partitions=PARTITIONS,
        replication_factor=1,
    )
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap_servers)
    await producer.start()
    try:
        await producer.send_and_wait(topic, value=value, key=key)
    finally:
        await producer.stop()


async def wait_until(predicate: Callable[[], bool], *, timeout_seconds: float = 30.0) -> None:
    """Poll a zero-argument predicate until it is true or fail the test."""
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition was not met before the timeout")
        await asyncio.sleep(0.05)


async def committed_offsets(group_id: str, topic: str) -> dict[int, int]:
    """Committed offsets of a group on the test topic (empty when none exist)."""
    admin = AIOKafkaAdminClient(bootstrap_servers=get_settings().kafka_bootstrap_servers)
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
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=get_settings().kafka_bootstrap_servers,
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


async def delete_topics(*topics: str) -> None:
    """Best-effort cleanup of per-test topics."""
    admin = AIOKafkaAdminClient(bootstrap_servers=get_settings().kafka_bootstrap_servers)
    try:
        await admin.start()
        for topic in topics:
            with contextlib.suppress(KafkaError):
                await admin.delete_topics([topic])
    finally:
        await admin.close()


async def run_evaluation_until(
    settings: Settings,
    predicate: Callable[[GpsConsumerService], bool],
    *,
    timeout_seconds: float = 30.0,
) -> evaluation_worker.EvaluationResources:
    """Run a real evaluation worker until ``predicate`` holds, then release everything."""
    resources = evaluation_worker.build_worker(settings)
    stop_event = asyncio.Event()
    task: asyncio.Task[None] | None = None
    try:
        await resources.dead_letters.start()
        await resources.consumer.start()
        task = asyncio.create_task(resources.consumer.run(stop_event))
        await wait_until(lambda: predicate(resources.service), timeout_seconds=timeout_seconds)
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
        await resources.engine.dispose()
    return resources


async def run_persistence_until(
    settings: Settings,
    predicate: Callable[[GpsConsumerService], bool],
    *,
    timeout_seconds: float = 30.0,
) -> gps_worker.WorkerResources:
    """Run the real persistence/projection worker (PostgreSQL + Redis) until ``predicate`` holds."""
    resources = gps_worker.build_worker(settings)
    stop_event = asyncio.Event()
    task: asyncio.Task[None] | None = None
    try:
        await resources.redis_client.start()
        await resources.dead_letters.start()
        await resources.consumer.start()
        task = asyncio.create_task(resources.consumer.run(stop_event))
        await wait_until(lambda: predicate(resources.service), timeout_seconds=timeout_seconds)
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
