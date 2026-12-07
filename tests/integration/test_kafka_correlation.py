"""A correlation id set while publishing reaches the consumer through Kafka headers."""

import asyncio
from uuid import uuid4

import pytest

from app.core.config import get_settings
from app.core.context import correlation_scope, get_correlation_id
from app.infrastructure.kafka_consumer import KafkaDeadLetterPublisher, KafkaGpsConsumer
from app.schemas.gps import GpsEvent
from app.services.gps_consumer import GpsConsumerService, NoopEventDeduplicator
from tests.integration.geo_support import make_event
from tests.integration.kafka_support import (
    PARTITIONS,
    delete_topics,
    publish_events,
    unique,
    wait_until,
)

pytestmark = pytest.mark.kafka


class CorrelationProbe:
    def __init__(self) -> None:
        self.seen: list[str | None] = []

    async def handle(self, event: GpsEvent) -> None:
        del event
        self.seen.append(get_correlation_id())


@pytest.mark.asyncio
async def test_the_publishers_correlation_id_is_visible_in_the_consumer() -> None:
    settings = get_settings()
    topic, dlq_topic = unique("gps.events.corr-test"), unique("gps.events.corr-dlq-test")
    probe = CorrelationProbe()
    dead_letters = KafkaDeadLetterPublisher(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=dlq_topic,
        partitions=PARTITIONS,
        replication_factor=1,
        delivery_timeout_seconds=15.0,
    )
    service = GpsConsumerService(
        handler=probe,
        dead_letter_publisher=dead_letters,
        deduplicator=NoopEventDeduplicator(),
        consumer_name="corr-test",
    )
    consumer = KafkaGpsConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=topic,
        group_id=unique("fp-corr-test"),
        partitions=PARTITIONS,
        replication_factor=1,
        poll_timeout_seconds=0.2,
        service=service,
        consumer_name="corr-test",
    )
    stop_event = asyncio.Event()
    task: asyncio.Task[None] | None = None

    try:
        with correlation_scope("trace-from-http-42"):
            await publish_events(topic, [make_event(uuid4(), (1.0, 2.0), seconds=0)])
        await publish_events(topic, [make_event(uuid4(), (1.0, 2.0), seconds=1)])  # no id bound

        await dead_letters.start()
        await consumer.start()
        task = asyncio.create_task(consumer.run(stop_event))
        await wait_until(lambda: len(probe.seen) >= 2)

        assert probe.seen[0] == "trace-from-http-42"
        assert probe.seen[1] not in (None, "trace-from-http-42")  # a fresh id was generated
    finally:
        stop_event.set()
        if task is not None:
            await asyncio.wait_for(task, timeout=30.0)
        await consumer.stop()
        await dead_letters.close()
        await delete_topics(topic, dlq_topic)
