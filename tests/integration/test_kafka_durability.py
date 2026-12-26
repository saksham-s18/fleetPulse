"""Topic durability and failure injection against the real SASL_SSL broker.

* Topic contract: explicit ``min.insync.replicas``/``retention.ms``, idempotent
  and race-safe creation, safe drift reconciliation that keeps foreign
  overrides, verify mode (never creates, never alters), refusal of
  data-loss changes without approval (and the approved provisioning path),
  and refusal of partition / replication-factor mismatches.
* Production durability shape on the three-broker cluster: replication factor
  3 with ``min.insync.replicas=2``. One broker down: writes are still
  acknowledged. Two down: nothing is acknowledged. After recovery a consumer
  group reads every acknowledged event exactly once and commits exactly the
  end offset. (A single broker cannot show this: Kafka caps the effective
  minimum ISR at the replication factor.)
* Broker restart (``docker restart`` of node 1, the controller) with a running
  GPS worker (real PostgreSQL and Redis): the producer and the group recover.
* DLQ delivery while the DLQ topic has too few in-sync replicas: the worker
  must stop without committing, and a restarted worker must dead-letter it.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import NewTopic
from aiokafka.errors import KafkaError
from aiokafka.protocol.metadata import MetadataRequest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.infrastructure.kafka import KafkaGpsEventPublisher
from app.infrastructure.kafka_consumer import KafkaDeadLetterPublisher
from app.infrastructure.kafka_topics import (
    MIN_INSYNC_REPLICAS,
    RETENTION_MS,
    TopicApprovalRequiredError,
    TopicConfigurationError,
    TopicOutcome,
    TopicPolicy,
    dlq_topic_policy,
    ensure_topic,
)
from app.schemas.gps import GpsEvent
from app.services.gps_consumer import DeadLetterPublishError, DeadLetterRecord, GpsConsumerError
from app.services.gps_publisher import GpsPublishError
from app.workers import gps_worker, kafka_topic_admin
from tests.integration.db_helpers import telemetry_count
from tests.integration.geo_support import GeoTracker, make_event
from tests.integration.kafka_secure_support import (
    BROKERS,
    SASL_BOOTSTRAP,
    SCRAM_512,
    admin_client,
    alter_topic,
    delete_secure_topics,
    describe_topic,
    end_offsets,
    event_ids,
    overrides_by_broker,
    produce_raw,
    read_all,
    restart_broker,
    secure_settings,
    start_followers,
    stop_broker_2,
    stop_broker_3,
    topic_configs,
    wait_for_isr,
    wait_for_secure_broker,
)

pytestmark = pytest.mark.kafka_secure

DYNAMIC = 1  # DescribeConfigs source: DYNAMIC_TOPIC_CONFIG


@pytest_asyncio.fixture
async def secure_broker() -> None:
    await wait_for_secure_broker()


def unique_topic(prefix: str = "durability.test") -> str:
    return f"{prefix}.{uuid4().hex[:12]}"


async def ensure(topic: str, **overrides: Any) -> TopicOutcome:
    options: dict[str, Any] = {
        "bootstrap_servers": SASL_BOOTSTRAP,
        "topic": topic,
        "partitions": 2,
        "replication_factor": 1,
        "security": SCRAM_512,
        "min_insync_replicas": 1,
        "retention_ms": 7_200_000,
    }
    options.update(overrides)
    return await ensure_topic(**options)


# ------------------------------------------------------------- topic contract
@pytest.mark.asyncio
async def test_topics_are_created_with_explicit_durability_and_idempotently(
    secure_broker: None,
) -> None:
    topic = unique_topic()
    try:
        # Three processes starting together: exactly one creates, none fails.
        outcomes = await asyncio.gather(*(ensure(topic) for _ in range(3)))
        assert outcomes.count(TopicOutcome.CREATED) >= 1
        assert set(outcomes) <= {TopicOutcome.CREATED, TopicOutcome.UNCHANGED}
        assert await ensure(topic) is TopicOutcome.UNCHANGED

        configs = await topic_configs(topic)
        assert configs[MIN_INSYNC_REPLICAS] == ("1", DYNAMIC)
        assert configs[RETENTION_MS] == ("7200000", DYNAMIC)
        described = await describe_topic(topic)
        assert len(described["partitions"]) == 2
        assert {len(p["replicas"]) for p in described["partitions"]} == {1}
    finally:
        await delete_secure_topics(topic)


@pytest.mark.asyncio
async def test_after_concurrent_creation_every_broker_serves_the_topic(
    secure_broker: None,
) -> None:
    """Eight processes per topic start together, on a cluster of three brokers.

    A broker learns about a new topic after the controller has confirmed it.
    Whoever returns from ``ensure_topic`` may talk to any broker next, so all of
    them must know the topic by then, whether this process created it or not.
    """
    topics = [unique_topic("startup") for _ in range(6)]
    admin = admin_client(SCRAM_512)
    await admin.start()

    async def start_process(topic: str) -> tuple[str, TopicOutcome, list[int]]:
        outcome = await ensure(topic, partitions=3, replication_factor=3, min_insync_replicas=2)
        nodes = [broker["node_id"] for broker in (await admin.describe_cluster())["brokers"]]
        assert len(nodes) == 3
        answers = await asyncio.gather(
            *(admin._send_request(MetadataRequest([topic]), node) for node in nodes)
        )
        described = [answer.to_object()["topics"][0] for answer in answers]
        return (
            topic,
            outcome,
            [0 if item["error_code"] else len(item["partitions"]) for item in described],
        )

    try:
        started = await asyncio.gather(*(start_process(t) for t in topics for _ in range(8)))
        assert {tuple(partitions) for _, _, partitions in started} == {(3, 3, 3)}
        for topic in topics:
            outcomes = [outcome for name, outcome, _ in started if name == topic]
            assert outcomes.count(TopicOutcome.CREATED) == 1
            assert outcomes.count(TopicOutcome.UNCHANGED) == 7
    finally:
        await admin.close()
        await delete_secure_topics(*topics)


@pytest.mark.asyncio
async def test_drift_is_reconciled_and_foreign_overrides_survive(secure_broker: None) -> None:
    topic = unique_topic()
    try:
        await ensure(topic)
        # An operator changes retention and adds an unrelated override with the
        # non-incremental API, which also drops min.insync.replicas.
        await alter_topic(topic, {RETENTION_MS: "3600000", "max.message.bytes": "2000000"})
        drifted = await topic_configs(topic)
        assert drifted[MIN_INSYNC_REPLICAS][1] != DYNAMIC

        assert await ensure(topic) is TopicOutcome.RECONCILED

        # Whoever asks next may ask any broker, so all of them know by now.
        agreed = {RETENTION_MS: "7200000", MIN_INSYNC_REPLICAS: "1", "max.message.bytes": "2000000"}
        assert await overrides_by_broker(topic) == [agreed] * 3
        configs = await topic_configs(topic)
        assert configs[RETENTION_MS] == ("7200000", DYNAMIC)
        assert configs[MIN_INSYNC_REPLICAS] == ("1", DYNAMIC)
        assert configs["max.message.bytes"] == ("2000000", DYNAMIC)
    finally:
        await delete_secure_topics(topic)


@pytest.mark.asyncio
async def test_verify_mode_refuses_drift_and_changes_nothing(secure_broker: None) -> None:
    topic = unique_topic()
    try:
        await ensure(topic)
        await alter_topic(topic, {MIN_INSYNC_REPLICAS: "1", RETENTION_MS: "3600000"})

        with pytest.raises(TopicConfigurationError, match=r"retention\.ms=3600000"):
            await ensure(topic, mode="verify")
        assert (await topic_configs(topic))[RETENTION_MS] == ("3600000", DYNAMIC)
    finally:
        await delete_secure_topics(topic)


@pytest.mark.asyncio
async def test_verify_mode_never_creates_a_missing_topic(secure_broker: None) -> None:
    topic = unique_topic()
    try:
        with pytest.raises(TopicConfigurationError, match="never creates topics"):
            await ensure(topic, mode="verify")
        assert (await describe_topic(topic))["error_code"] == 3  # UNKNOWN_TOPIC_OR_PARTITION
    finally:
        await delete_secure_topics(topic)


@pytest.mark.asyncio
async def test_retention_reduction_needs_explicit_approval(secure_broker: None) -> None:
    gps, gps_dlq, eval_dlq = (
        unique_topic("prov.gps"),
        unique_topic("prov.dlq"),
        unique_topic("prov.evaldlq"),
    )
    settings = secure_settings(
        kafka_gps_topic=gps,
        kafka_gps_dlq_topic=gps_dlq,
        kafka_evaluation_dlq_topic=eval_dlq,
        kafka_gps_partitions=1,
        kafka_gps_replication_factor=3,
        kafka_min_insync_replicas=2,
        kafka_gps_retention_ms=7_200_000,
        kafka_dlq_retention_ms=86_400_000,
    )
    try:
        # Provisioning creates all three topics.
        code, report = await kafka_topic_admin.run_topics(settings, apply=True, approved=set())
        assert code == kafka_topic_admin.EXIT_OK
        assert set(report["results"].values()) == {"created"}

        # Someone extended GPS retention to 30 days; the configured 2 h would
        # delete almost all of it. The runtime worker refuses and changes nothing.
        await alter_topic(gps, {MIN_INSYNC_REPLICAS: "2", RETENTION_MS: "2592000000"})
        with pytest.raises(TopicApprovalRequiredError, match="shorter retention"):
            await ensure(
                gps, partitions=1, replication_factor=3, min_insync_replicas=2,
                retention_ms=7_200_000,
            )  # fmt: skip
        assert (await topic_configs(gps))[RETENTION_MS] == ("2592000000", DYNAMIC)

        # Provisioning without approval: refused, exit 3, nothing changed.
        code, report = await kafka_topic_admin.run_topics(settings, apply=True, approved=set())
        assert code == kafka_topic_admin.EXIT_APPROVAL_REQUIRED
        assert report["results"][gps] == "approval_required"
        assert (await topic_configs(gps))[RETENTION_MS] == ("2592000000", DYNAMIC)

        # Explicit, per-topic approval applies it.
        code, report = await kafka_topic_admin.run_topics(settings, apply=True, approved={gps})
        assert code == kafka_topic_admin.EXIT_OK
        assert report["results"][gps] == "reconciled"
        assert (await topic_configs(gps))[RETENTION_MS] == ("7200000", DYNAMIC)
    finally:
        await delete_secure_topics(gps, gps_dlq, eval_dlq)


@pytest.mark.asyncio
async def test_partition_count_mismatch_is_refused_in_both_modes(secure_broker: None) -> None:
    topic = unique_topic()
    try:
        await ensure(topic, partitions=2)
        for mode in ("reconcile", "verify"):
            with pytest.raises(TopicConfigurationError, match="2 partitions"):
                await ensure(topic, partitions=3, mode=mode)
        assert len((await describe_topic(topic))["partitions"]) == 2
    finally:
        await delete_secure_topics(topic)


@pytest.mark.asyncio
async def test_replication_factor_above_the_broker_count_creates_nothing(
    secure_broker: None,
) -> None:
    topic = unique_topic()
    try:
        with pytest.raises(TopicConfigurationError, match=f"only {BROKERS} broker"):
            await ensure(topic, replication_factor=BROKERS + 1, min_insync_replicas=2)
        assert (await describe_topic(topic))["error_code"] == 3  # UNKNOWN_TOPIC_OR_PARTITION
    finally:
        await delete_secure_topics(topic)


@pytest.mark.asyncio
async def test_replication_factor_mismatch_on_an_existing_topic_is_refused(
    secure_broker: None,
) -> None:
    topic = unique_topic()
    try:
        await ensure(topic)
        with pytest.raises(TopicConfigurationError, match="replication factor 1"):
            # Production-shaped settings pointed at a dev-shaped topic (both
            # replication factors are possible on this cluster).
            await ensure(topic, replication_factor=2, min_insync_replicas=2)
    finally:
        await delete_secure_topics(topic)


# ------------------------------------------------- insufficient in-sync replicas
def gps_event(vehicle: Any = None) -> GpsEvent:
    return GpsEvent(
        event_id=uuid4(),
        vehicle_id=vehicle or uuid4(),
        latitude=52.52,
        longitude=13.405,
        speed_kmph=30.0,
        heading=10.0,
        recorded_at=datetime.now(UTC) - timedelta(seconds=5),
    )


def dead_letter(topic: str, offset: int) -> DeadLetterRecord:
    return DeadLetterRecord(
        topic=topic,
        partition=0,
        offset=offset,
        timestamp_ms=None,
        key=None,
        payload=b"{}",
        error_type="schema_validation",
        error_message="isr test",
    )


# Replica order of the ISR test's partitions. KRaft elects the first live
# in-sync replica in assignment order, so stopping node 3 (the first leader)
# hands leadership to node 1 while two replicas are still in sync, and
# stopping node 2 afterwards leaves node 1 leading. Leadership must not move
# once the ISR is below min.insync.replicas: a replica elected then may carry a
# stale high watermark, which Kafka (KAFKA-15583, 3.7+) does not advance under
# min ISR, so it answers ListOffsets with LEADER_NOT_AVAILABLE until the ISR
# recovers. With broker-chosen placement that happened whenever node 2 led.
ISR_TEST_REPLICAS = [3, 1, 2]


async def create_pinned_topic(topic: str, replicas: list[int], policy: TopicPolicy) -> None:
    """Create a one-partition topic with an explicit replica order and ``policy``."""
    admin = admin_client()
    await admin.start()
    try:
        await admin.create_topics(
            [
                NewTopic(
                    topic,
                    num_partitions=-1,
                    replication_factor=-1,
                    replica_assignments={0: replicas},
                    topic_configs={
                        MIN_INSYNC_REPLICAS: str(policy.min_insync_replicas),
                        RETENTION_MS: str(policy.retention_ms),
                    },
                )
            ]
        )
    finally:
        await admin.close()


async def leaders(*topics: str) -> list[int]:
    return [int((await describe_topic(t))["partitions"][0]["leader"]) for t in topics]


async def consume_and_commit(topic: str, group: str, minimum: int) -> list[Any]:
    """Read ``topic`` from the start in ``group`` and commit what was read."""
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=SASL_BOOTSTRAP,
        group_id=group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        **SCRAM_512.client_kwargs(),
    )
    await consumer.start()
    records: list[Any] = []
    try:
        loop = asyncio.get_running_loop()
        deadline, quiet_until = loop.time() + 60, None
        while loop.time() < deadline:
            got = [r for rs in (await consumer.getmany(timeout_ms=500)).values() for r in rs]
            records.extend(got)
            if len(records) >= minimum:
                if got or quiet_until is None:
                    quiet_until = loop.time() + 2
                elif loop.time() >= quiet_until:
                    break
        await consumer.commit()
    finally:
        await consumer.stop()
    return records


@pytest.mark.asyncio
async def test_rf3_min_isr2_survives_one_broker_and_refuses_with_two_down(
    secure_broker: None,
) -> None:
    topic, dlq, group = unique_topic("isr.gps"), unique_topic("isr.dlq"), uuid4().hex
    # Production shape: three replicas, two must acknowledge every write.
    policy = TopicPolicy(min_insync_replicas=2, retention_ms=7_200_000)
    common: dict[str, Any] = {
        "bootstrap_servers": SASL_BOOTSTRAP,
        "partitions": 1,
        "replication_factor": 3,
        "delivery_timeout_seconds": 8,
        "security": SCRAM_512,
        "topic_policy": policy,
    }
    publisher = KafkaGpsEventPublisher(topic=topic, **common)
    dead_letters = KafkaDeadLetterPublisher(topic=dlq, **common)
    before, one_down, during, after = gps_event(), gps_event(), gps_event(), gps_event()
    try:
        # Pre-created with a fixed replica order (ISR_TEST_REPLICAS); the
        # publishers' topic check accepts them unchanged.
        for name in (topic, dlq):
            await create_pinned_topic(name, ISR_TEST_REPLICAS, policy)
        await publisher.start()
        await dead_letters.start()
        await wait_for_isr(topic, 3)
        await wait_for_isr(dlq, 3)
        assert await leaders(topic, dlq) == [3, 3]
        await publisher.publish(before)

        # One broker lost (the leader): two replicas remain in sync, leadership
        # fails over to node 1 and writes are acknowledged.
        await stop_broker_3()
        await wait_for_isr(topic, 2)
        await wait_for_isr(dlq, 2)
        assert await leaders(topic, dlq) == [1, 1]
        await publisher.publish(one_down)
        await dead_letters.publish(dead_letter(topic, 1))
        assert await end_offsets(topic, 1) == {0: 2}
        assert await end_offsets(dlq, 1) == {0: 1}

        # Two lost: one replica in sync, two required -> NOT_ENOUGH_REPLICAS.
        await stop_broker_2()
        await wait_for_isr(topic, 1)
        await wait_for_isr(dlq, 1)
        assert await leaders(topic, dlq) == [1, 1]  # leadership did not move
        with pytest.raises(GpsPublishError, match="delivery failed"):
            await publisher.publish(during)
        with pytest.raises(DeadLetterPublishError):
            await dead_letters.publish(dead_letter(topic, 2))
        # Nothing was appended while the ISR was insufficient.
        assert await end_offsets(topic, 1) == {0: 2}
        assert await end_offsets(dlq, 1) == {0: 1}

        await start_followers()
        await wait_for_isr(topic, 3)
        await publisher.publish(after)
    finally:
        await start_followers()  # never leave the cluster degraded for later tests
        await asyncio.wait_for(publisher.close(), timeout=60)
        await asyncio.wait_for(dead_letters.close(), timeout=60)

    try:
        records = await consume_and_commit(topic, group, minimum=3)
        ids = event_ids(records)
        # Every acknowledged event is durable and consumed exactly once.
        for acknowledged in (before, one_down, after):
            assert ids.count(str(acknowledged.event_id)) == 1
        # The refused event was never acknowledged. The producer may still have
        # delivered it once the ISR recovered (it stays buffered and is retried
        # with the same idempotent sequence number): at most once, never twice.
        assert ids.count(str(during.event_id)) <= 1
        # Offsets: contiguous, no gaps or repeats, and the group committed
        # exactly the end of the log.
        offsets = [record.offset for record in records]
        assert offsets == list(range(len(records)))
        end = await end_offsets(topic, 1)
        assert end == {0: len(records)}
        assert await committed(group, topic) == end
    finally:
        await delete_secure_topics(topic, dlq)


# ------------------------------------------------- worker-level failure injection
async def committed(group: str, topic: str, partitions: int = 1) -> dict[int, int]:
    admin = admin_client(SCRAM_512)
    await admin.start()
    try:
        result = await admin.list_consumer_group_offsets(
            group, partitions=[TopicPartition(topic, p) for p in range(partitions)]
        )
    except KafkaError:
        return {}
    finally:
        await admin.close()
    return {tp.partition: meta.offset for tp, meta in result.items() if meta.offset >= 0}


def worker_settings(topic: str, dlq: str, group: str, prefix: str, **extra: Any) -> Settings:
    # Production shape: stopping any one broker never makes a topic unwritable.
    extra.setdefault("kafka_gps_replication_factor", 3)
    extra.setdefault("kafka_min_insync_replicas", 2)
    return secure_settings(
        kafka_gps_topic=topic,
        kafka_gps_dlq_topic=dlq,
        kafka_consumer_group_id=group,
        kafka_gps_partitions=1,
        kafka_consumer_poll_timeout_seconds=0.2,
        kafka_retry_delay_seconds=0.01,
        kafka_delivery_timeout_seconds=6.0,
        kafka_gps_retention_ms=7_200_000,
        kafka_dlq_retention_ms=86_400_000,
        redis_key_prefix=prefix,
        **extra,
    )


class RunningWorker:
    """A real GPS worker (Kafka over SASL_SSL, PostgreSQL, Redis) in a task."""

    def __init__(self, settings: Settings) -> None:
        self.resources = gps_worker.build_worker(settings)
        self.stop_event = asyncio.Event()
        self.task: asyncio.Task[None] | None = None

    async def __aenter__(self) -> RunningWorker:
        await self.resources.redis_client.start()
        await self.resources.dead_letters.start()
        await self.resources.consumer.start()
        self.task = asyncio.create_task(self.resources.consumer.run(self.stop_event))
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.stop_event.set()
        if self.task is not None and not self.task.done():
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.task, timeout=30)
        await self.resources.consumer.stop()
        await asyncio.wait_for(self.resources.dead_letters.close(), timeout=60)
        await self.resources.redis_client.close()
        await self.resources.engine.dispose()


async def wait_for(predicate: Any, timeout: float = 60.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not await predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met before the timeout")
        await asyncio.sleep(0.25)


@pytest.mark.asyncio
async def test_producer_and_consumer_group_recover_after_a_broker_restart(
    secure_broker: None,
    geo: GeoTracker,
    namespace: str,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    topic, dlq, group = unique_topic("restart.gps"), unique_topic("restart.dlq"), uuid4().hex
    settings = worker_settings(topic, dlq, group, namespace)
    vehicle = await geo.vehicle()
    first = make_event(vehicle, geo.anchor, seconds=-20)
    second = make_event(vehicle, geo.anchor, seconds=-10).model_copy(update={"event_id": uuid4()})
    publisher = KafkaGpsEventPublisher(
        bootstrap_servers=SASL_BOOTSTRAP,
        topic=topic,
        partitions=settings.kafka_gps_partitions,
        replication_factor=settings.kafka_gps_replication_factor,
        delivery_timeout_seconds=30,
        security=SCRAM_512,
    )
    try:
        async with RunningWorker(settings) as worker:
            await publisher.start()
            await publisher.publish(first)
            await wait_for(lambda: _persisted(db_session_factory, first))

            await restart_broker()

            # The same producer reconnects; aiokafka retries inside the bound.
            await publisher.publish(second)
            await wait_for(lambda: _persisted(db_session_factory, second), timeout=120)
            assert worker.task is not None and not worker.task.done(), (
                "the consumer must survive a broker restart"
            )
            await wait_for(lambda: _committed_at_least(group, topic, 2), timeout=60)
    finally:
        await publisher.close()
        await delete_secure_topics(topic, dlq)


async def _persisted(session_factory: async_sessionmaker[AsyncSession], event: GpsEvent) -> bool:
    return await telemetry_count(session_factory, event.event_id) == 1


async def _committed_at_least(group: str, topic: str, offset: int) -> bool:
    return (await committed(group, topic)).get(0, -1) >= offset


@pytest.mark.asyncio
async def test_dlq_outage_stops_the_worker_without_losing_the_record(
    secure_broker: None,
    geo: GeoTracker,
    namespace: str,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    topic, dlq, group = unique_topic("dlqfail.gps"), unique_topic("dlqfail.dlq"), uuid4().hex
    settings = worker_settings(topic, dlq, group, namespace)
    vehicle = await geo.vehicle()
    valid = make_event(vehicle, geo.anchor, seconds=-30)
    # Future-dated beyond the 300 s skew: permanently invalid, must be dead-lettered.
    invalid = valid.model_copy(
        update={"event_id": uuid4(), "recorded_at": datetime.now(UTC) + timedelta(days=1)}
    )
    try:
        async with RunningWorker(settings) as worker:
            await produce_raw(SCRAM_512, topic, json.dumps(valid.model_dump(mode="json")).encode())
            await wait_for(lambda: _persisted(db_session_factory, valid))
            await wait_for(lambda: _committed_at_least(group, topic, 1))

            # An operator makes the dead-letter topic need all three replicas and
            # a broker is lost: every DLQ write is refused (NOT_ENOUGH_REPLICAS);
            # the GPS topic (min.insync.replicas=2) stays writable.
            await alter_topic(dlq, {MIN_INSYNC_REPLICAS: "3", RETENTION_MS: "86400000"})
            await stop_broker_2()
            try:
                await wait_for_isr(dlq, 2)
                await produce_raw(
                    SCRAM_512, topic, json.dumps(invalid.model_dump(mode="json")).encode()
                )
                assert worker.task is not None
                with pytest.raises(GpsConsumerError, match="could not be dead-lettered"):
                    await asyncio.wait_for(asyncio.shield(worker.task), timeout=90)

                # Fail-stop: the undeliverable record's offset was not committed.
                assert await committed(group, topic) == {0: 1}
                assert await end_offsets(dlq, 1) == {0: 0}
            finally:
                await start_followers()
            await wait_for_isr(dlq, 3)

        # A restarted worker would have to LOWER min.insync.replicas (3 -> 2):
        # a data-loss-risk change it must refuse rather than apply silently.
        with pytest.raises(TopicApprovalRequiredError, match="fewer replicas"):
            await ensure_topic(
                bootstrap_servers=SASL_BOOTSTRAP,
                topic=dlq,
                partitions=1,
                replication_factor=3,
                security=SCRAM_512,
                policy=dlq_topic_policy(settings),
            )
        assert (await topic_configs(dlq))[MIN_INSYNC_REPLICAS] == ("3", DYNAMIC)
        # The operator restores the agreed setting.
        await alter_topic(dlq, {MIN_INSYNC_REPLICAS: "2", RETENTION_MS: "86400000"})

        # A restarted worker re-reads the record, dead-letters it and commits.
        async with RunningWorker(settings):
            await wait_for(lambda: _committed_at_least(group, topic, 2), timeout=90)

        envelopes = await read_all(dlq, minimum=1)
        originals = [json.loads(record.value)["original_offset"] for record in envelopes]
        # At-least-once: the record is in the DLQ (a retried send of the failed
        # attempt may add a duplicate envelope, which DLQ registration dedupes).
        assert 1 in originals
        assert await telemetry_count(db_session_factory, invalid.event_id) == 0
    finally:
        await delete_secure_topics(topic, dlq)
