"""The evaluation group and the persistence group are independent consumers.

Needs Kafka, a migrated PostgreSQL and Redis::

    docker compose up -d kafka postgres redis
    alembic upgrade head
    pytest -m kafka_postgres_redis tests/integration/test_evaluation_isolation.py
"""

import asyncio

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.models.enums import AlertType
from tests.integration.db_helpers import telemetry_count
from tests.integration.geo_support import GeoTracker, make_event, offset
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


@pytest.mark.asyncio
async def test_each_group_keeps_its_own_offsets_and_sees_every_event(
    geo: GeoTracker,
    namespace: str,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    topic = unique("gps.events.iso-test")
    eval_dlq, gps_dlq = unique("gps.events.eval-dlq-test"), unique("gps.events.dlq-test")
    eval_group, gps_group = unique("fp-eval-test"), unique("fp-gps-test")
    vehicle_id = await geo.vehicle()
    zone = await geo.circle()
    events = [
        make_event(vehicle_id, offset(geo.anchor, 0, 10), seconds=0),
        make_event(vehicle_id, offset(geo.anchor, 0, 5000), seconds=60),
    ]
    evaluation = evaluation_settings(topic=topic, dlq_topic=eval_dlq, group_id=eval_group)
    persistence = persistence_settings(
        topic=topic, dlq_topic=gps_dlq, group_id=gps_group, prefix=namespace
    )

    try:
        await publish_events(topic, events)

        # The evaluation group finishes while the persistence group does not even exist yet.
        await run_evaluation_until(evaluation, lambda service: service.stats.processed >= 2)
        assert [a.type for a in await geo.alerts(vehicle_id, geofence_id=zone.id)] == [
            AlertType.GEOFENCE_ENTER,
            AlertType.GEOFENCE_EXIT,
        ]
        assert await telemetry_count(db_session_factory, events[0].event_id) == 0
        assert await committed_offsets(eval_group, topic) == {0: 2}
        assert await committed_offsets(gps_group, topic) == {}

        # Consuming the topic in one group did not consume it for the other.
        persisted = await run_persistence_until(
            persistence, lambda service: service.stats.processed >= 2
        )
        assert persisted.service.stats.telemetry_inserted == 2
        for event in events:
            assert await telemetry_count(db_session_factory, event.event_id) == 1
        assert await committed_offsets(gps_group, topic) == {0: 2}
        assert await committed_offsets(eval_group, topic) == {0: 2}  # unchanged
    finally:
        await delete_topics(topic, eval_dlq, gps_dlq)


@pytest.mark.asyncio
async def test_both_groups_can_run_at_the_same_time(
    geo: GeoTracker,
    namespace: str,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    topic = unique("gps.events.iso-test")
    eval_dlq, gps_dlq = unique("gps.events.eval-dlq-test"), unique("gps.events.dlq-test")
    eval_group, gps_group = unique("fp-eval-test"), unique("fp-gps-test")
    vehicle_id = await geo.vehicle()
    zone = await geo.circle()
    events = [
        make_event(vehicle_id, offset(geo.anchor, 0, 10), seconds=0),
        make_event(vehicle_id, offset(geo.anchor, 0, 20), seconds=10),
        make_event(vehicle_id, offset(geo.anchor, 0, 5000), seconds=60),
    ]

    try:
        await publish_events(topic, events)

        evaluated, persisted = await asyncio.gather(
            run_evaluation_until(
                evaluation_settings(topic=topic, dlq_topic=eval_dlq, group_id=eval_group),
                lambda service: service.stats.processed >= 3,
            ),
            run_persistence_until(
                persistence_settings(
                    topic=topic, dlq_topic=gps_dlq, group_id=gps_group, prefix=namespace
                ),
                lambda service: service.stats.processed >= 3,
            ),
        )

        assert evaluated.service.stats.processed == persisted.service.stats.processed == 3
        assert persisted.service.stats.telemetry_inserted == 3
        assert [a.type for a in await geo.alerts(vehicle_id, geofence_id=zone.id)] == [
            AlertType.GEOFENCE_ENTER,
            AlertType.GEOFENCE_EXIT,
        ]
        assert await committed_offsets(eval_group, topic) == {0: 3}
        assert await committed_offsets(gps_group, topic) == {0: 3}
    finally:
        await delete_topics(topic, eval_dlq, gps_dlq)
