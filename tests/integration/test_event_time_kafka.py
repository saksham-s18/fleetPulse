"""Direct Kafka injection into both real consumers (Kafka + PostgreSQL + Redis).

A direct producer bypasses the API, so it sends no trusted ingestion header and
may forge one. Both the persistence/projection worker and the evaluation worker
must dead-letter a future-dated event once (no retries), never persist it,
never project it, never evaluate it, and keep processing valid events.
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.infrastructure.kafka import ensure_topic
from app.repositories.live_location import LiveLocationRepository
from app.schemas.gps import GpsEvent
from app.services.event_time import INGESTED_AT_HEADER, format_ingested_at
from tests.integration.db_helpers import telemetry_count
from tests.integration.geo_support import GeoTracker, make_event
from tests.integration.kafka_support import (
    PARTITIONS,
    committed_offsets,
    delete_topics,
    evaluation_settings,
    publish_events,
    run_evaluation_until,
    run_persistence_until,
    unique,
)

pytestmark = pytest.mark.kafka_postgres_redis


def persistence_settings(*, topic: str, dlq_topic: str, group_id: str, prefix: str) -> Settings:
    return get_settings().model_copy(
        update={
            "kafka_gps_topic": topic,
            "kafka_gps_dlq_topic": dlq_topic,
            "kafka_consumer_group_id": group_id,
            "kafka_gps_partitions": PARTITIONS,
            "kafka_gps_replication_factor": 1,
            "kafka_consumer_poll_timeout_seconds": 0.2,
            "kafka_retry_delay_seconds": 0.01,
            "redis_key_prefix": prefix,
        }
    )


async def inject(topic: str, event: GpsEvent, *, header: bytes | None = None) -> None:
    """Publish like an untrusted direct producer (optionally with a forged header)."""
    bootstrap = get_settings().kafka_bootstrap_servers
    await ensure_topic(
        bootstrap_servers=bootstrap, topic=topic, partitions=PARTITIONS, replication_factor=1
    )
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap)
    await producer.start()
    try:
        await producer.send_and_wait(
            topic,
            value=json.dumps(event.model_dump(mode="json")).encode(),
            key=str(event.vehicle_id).encode(),
            headers=[(INGESTED_AT_HEADER, header)] if header is not None else None,
        )
    finally:
        await producer.stop()


async def consume_all(topic: str, count: int, *, timeout_seconds: float = 20.0) -> list[Any]:
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=get_settings().kafka_bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=None,
    )
    await consumer.start()
    records: list[Any] = []
    try:
        deadline = asyncio.get_running_loop().time() + timeout_seconds
        while len(records) < count and asyncio.get_running_loop().time() < deadline:
            for batch in (await consumer.getmany(timeout_ms=500)).values():
                records.extend(batch)
    finally:
        await consumer.stop()
    assert len(records) >= count, f"expected {count} records on {topic}, got {len(records)}"
    return records


@pytest.mark.asyncio
async def test_direct_kafka_injection_is_rejected_by_both_consumers(
    geo: GeoTracker,
    namespace: str,
    redis_client: Redis,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    topic = unique("gps.events.m1-test")
    gps_dlq, eval_dlq = unique("gps.events.dlq-m1"), unique("gps.events.eval-dlq-m1")
    gps_group, eval_group = unique("fp-gps-m1"), unique("fp-eval-m1")
    vehicle = await geo.vehicle()
    zone = await geo.circle()
    now = datetime.now(UTC)

    def at(recorded_at: datetime) -> GpsEvent:
        return make_event(vehicle, geo.anchor, seconds=0).model_copy(
            update={"event_id": uuid4(), "recorded_at": recorded_at}
        )

    no_header = at(now + timedelta(days=1))
    forged = at(now + timedelta(days=2))
    valid_direct = at(now - timedelta(minutes=2))
    valid_api = at(now - timedelta(minutes=1))
    try:
        await inject(topic, no_header)
        # A forged future header cannot loosen validation (min with the clock).
        await inject(topic, forged, header=format_ingested_at(now + timedelta(days=3)))
        await inject(topic, valid_direct)  # a plausible direct event is still accepted
        await publish_events(topic, [valid_api])  # the API producer stamps the header

        persisted = await run_persistence_until(
            persistence_settings(
                topic=topic, dlq_topic=gps_dlq, group_id=gps_group, prefix=namespace
            ),
            lambda service: service.stats.received >= 4,
        )
        stats = persisted.service.stats
        assert (stats.quarantined, stats.invalid, stats.processed, stats.retries) == (2, 2, 2, 0)
        assert await committed_offsets(gps_group, topic) == {0: 4}
        for rejected in (no_header, forged):
            assert await telemetry_count(db_session_factory, rejected.event_id) == 0
        for accepted in (valid_direct, valid_api):
            assert await telemetry_count(db_session_factory, accepted.event_id) == 1
        latest = await LiveLocationRepository(redis_client, prefix=namespace).latest(vehicle)
        assert latest is not None and latest.event_id == valid_api.event_id

        envelopes = [json.loads(record.value) for record in await consume_all(gps_dlq, 2)]
        assert {envelope["event_id"] for envelope in envelopes} == {
            str(no_header.event_id),
            str(forged.event_id),
        }
        for envelope in envelopes:
            assert envelope["error"]["type"] == "invalid_event_time"
            assert envelope["attempts"] == 1
            ingested = datetime.fromisoformat(envelope["original_ingested_at"])
            assert now - timedelta(minutes=5) < ingested < datetime.now(UTC) + timedelta(seconds=1)
            # The original payload is preserved byte for byte (base64 or text).
            assert envelope["payload"]

        evaluated = await run_evaluation_until(
            evaluation_settings(topic=topic, dlq_topic=eval_dlq, group_id=eval_group),
            lambda service: service.stats.received >= 4,
        )
        eval_stats = evaluated.service.stats
        assert (eval_stats.quarantined, eval_stats.processed) == (2, 2)
        alerts = await geo.alerts(vehicle, geofence_id=zone.id)
        assert {alert.event_id for alert in alerts} <= {valid_direct.event_id, valid_api.event_id}
        assert len(alerts) == 1  # one enter, from the first valid event
        state = await geo.state(zone.id, vehicle)
        assert state is not None and state.last_event_id == valid_api.event_id
        eval_envelopes = [json.loads(record.value) for record in await consume_all(eval_dlq, 2)]
        assert {envelope["error"]["type"] for envelope in eval_envelopes} == {"invalid_event_time"}
    finally:
        await delete_topics(topic, gps_dlq, eval_dlq)
