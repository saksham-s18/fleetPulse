"""Least-privilege ACLs against the real authorizing broker (marker ``kafka_secure``).

The kafka-secure cluster runs the KRaft ``StandardAuthorizer`` with
deny-by-default. Each test grants a role principal (created by
``init-scram.sh`` with no permissions) exactly the rules
:func:`app.infrastructure.kafka_acls.role_acls` derives, then checks that the
application's own clients work and that operations outside the role are
refused by the broker. Topics are provisioned by the ``topic-admin`` role
through :mod:`app.workers.kafka_topic_admin`; runtime roles use
``KAFKA_TOPIC_CONFIG_MODE=verify``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import NewTopic
from aiokafka.admin.config_resource import ConfigResource, ConfigResourceType
from aiokafka.errors import KafkaError

from app.core.config import Settings
from app.infrastructure.kafka import KafkaGpsEventPublisher
from app.infrastructure.kafka_acls import AclRule, role_acls
from app.infrastructure.kafka_consumer import KafkaDeadLetterPublisher
from app.infrastructure.kafka_dlq import KafkaDlqPayloadReader, KafkaDlqReplayPublisher
from app.infrastructure.kafka_security import KafkaSecurity
from app.infrastructure.kafka_topics import (
    TopicConfigurationError,
    dlq_topic_policy,
    ensure_topic,
    gps_topic_policy,
)
from app.schemas.gps import GpsEvent
from app.services.gps_consumer import DeadLetterRecord
from app.workers import kafka_topic_admin
from tests.integration.kafka_secure_support import (
    ROLE_PASSWORD,
    SASL_BOOTSTRAP,
    admin_client,
    delete_secure_topics,
    describe_topic,
    grant,
    revoke,
    role_security,
    secure_settings,
    wait_for_secure_broker,
)

pytestmark = pytest.mark.kafka_secure

TOPIC_AUTHORIZATION_FAILED = 29


@dataclass
class AclEnv:
    settings: Settings
    granted: list[tuple[str, list[AclRule]]] = field(default_factory=list)

    @property
    def gps(self) -> str:
        return self.settings.kafka_gps_topic

    @property
    def gps_dlq(self) -> str:
        return self.settings.kafka_gps_dlq_topic

    @property
    def eval_dlq(self) -> str:
        return self.settings.kafka_evaluation_dlq_topic

    async def role(self, role: str, user: str) -> KafkaSecurity:
        """Grant ``user`` exactly the ACLs of ``role``; return its client security."""
        rules = role_acls(self.settings, role)
        await grant(f"User:{user}", rules)
        self.granted.append((f"User:{user}", rules))
        return role_security(user)

    def as_user(self, user: str) -> Settings:
        return self.settings.model_copy(
            update={"kafka_sasl_username": user, "kafka_sasl_password": ROLE_PASSWORD}
        )


@pytest_asyncio.fixture
async def env() -> AsyncIterator[AclEnv]:
    await wait_for_secure_broker()
    suffix = uuid4().hex[:10]
    settings = secure_settings(
        kafka_gps_topic=f"acl.gps.{suffix}",
        kafka_gps_dlq_topic=f"acl.gps.dlq.{suffix}",
        kafka_evaluation_dlq_topic=f"acl.eval.dlq.{suffix}",
        kafka_consumer_group_id=f"acl.gps.group.{suffix}",
        kafka_evaluation_consumer_group_id=f"acl.eval.group.{suffix}",
        kafka_gps_partitions=1,
        kafka_gps_replication_factor=3,
        kafka_min_insync_replicas=2,
        kafka_gps_retention_ms=7_200_000,
        kafka_dlq_retention_ms=86_400_000,
        kafka_topic_config_mode="verify",
        kafka_delivery_timeout_seconds=10.0,
    )
    environment = AclEnv(settings)
    try:
        # Provisioning is a separate, privileged step (topic-admin role only).
        await environment.role("topic-admin", "fp-topic-admin")
        code, report = await kafka_topic_admin.run_topics(
            environment.as_user("fp-topic-admin"), apply=True, approved=set()
        )
        assert code == kafka_topic_admin.EXIT_OK, report
        assert set(report["results"].values()) == {"created"}
        yield environment
    finally:
        for principal, rules in environment.granted:
            with contextlib.suppress(Exception):
                await revoke(principal, rules)
        await delete_secure_topics(
            settings.kafka_gps_topic,
            settings.kafka_gps_dlq_topic,
            settings.kafka_evaluation_dlq_topic,
        )


def gps_event() -> GpsEvent:
    return GpsEvent(
        event_id=uuid4(),
        vehicle_id=uuid4(),
        latitude=52.52,
        longitude=13.405,
        speed_kmph=30.0,
        heading=10.0,
        recorded_at=datetime.now(UTC) - timedelta(seconds=5),
    )


# ------------------------------------------------------------ probe helpers
async def can_produce(security: KafkaSecurity, topic: str) -> bool:
    producer = AIOKafkaProducer(
        bootstrap_servers=SASL_BOOTSTRAP,
        acks="all",
        enable_idempotence=True,
        request_timeout_ms=5_000,
        **security.client_kwargs(),
    )
    try:
        # Without Write on any topic even InitProducerId (idempotence) is refused.
        await producer.start()
        await asyncio.wait_for(producer.send_and_wait(topic, b"probe"), timeout=15)
        return True
    except (KafkaError, TimeoutError):
        return False
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(producer.stop(), timeout=15)


async def consume(
    security: KafkaSecurity, topic: str, group: str | None, *, minimum: int = 1
) -> list[Any]:
    """Records read from the start of ``topic`` (committing in ``group``); raises on denial."""
    consumer = AIOKafkaConsumer(
        bootstrap_servers=SASL_BOOTSTRAP,
        group_id=group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        request_timeout_ms=10_000,
        **security.client_kwargs(),
    )
    await consumer.start()
    try:
        if group is None:
            consumer.assign([TopicPartition(topic, 0)])
            await consumer.seek_to_beginning()
        else:
            consumer.subscribe([topic])
        records: list[Any] = []
        deadline = asyncio.get_running_loop().time() + 20
        while len(records) < minimum and asyncio.get_running_loop().time() < deadline:
            batch = await consumer.getmany(timeout_ms=500)
            records.extend(r for rs in batch.values() for r in rs)
        if group is not None and records:
            await consumer.commit()
        return records
    finally:
        await consumer.stop()


async def denied_consume(security: KafkaSecurity, topic: str, group: str | None) -> bool:
    try:
        records = await consume(security, topic, group)
    except KafkaError:
        return True
    return not records  # no error but nothing readable is also a refusal


async def topic_error(security: KafkaSecurity, topic: str) -> int:
    admin = admin_client(security)
    await admin.start()
    try:
        described = await admin.describe_topics([topic])
    finally:
        await admin.close()
    return int(described[0]["error_code"])


async def can_create_topic(security: KafkaSecurity, topic: str) -> bool:
    admin = admin_client(security)
    await admin.start()
    try:
        response = await admin.create_topics([NewTopic(topic, 1, 3)])
        errors = response.to_object()["topic_errors"]
        return all(error["error_code"] == 0 for error in errors)
    except KafkaError:
        return False
    finally:
        await admin.close()


async def can_alter_configs(security: KafkaSecurity, topic: str) -> bool:
    admin = admin_client(security)
    await admin.start()
    try:
        responses = await admin.alter_configs(
            [ConfigResource(ConfigResourceType.TOPIC, topic, configs={"retention.ms": "3600000"})]
        )
        codes = [r["error_code"] for resp in responses for r in resp.to_object()["resources"]]
        return all(code == 0 for code in codes)
    except KafkaError:
        return False
    finally:
        await admin.close()


async def can_delete_topic(security: KafkaSecurity, topic: str) -> bool:
    admin = admin_client(security)
    await admin.start()
    try:
        with contextlib.suppress(KafkaError):
            await admin.delete_topics([topic], timeout_ms=5_000)
    finally:
        await admin.close()
    await asyncio.sleep(1)
    return int((await describe_topic(topic))["error_code"]) != 0


async def assert_no_administration(security: KafkaSecurity, env: AclEnv) -> None:
    assert not await can_create_topic(security, f"acl.rogue.{uuid4().hex[:8]}")
    assert not await can_alter_configs(security, env.gps)
    assert not await can_delete_topic(security, env.gps)


# ------------------------------------------------------------------- roles
@pytest.mark.asyncio
async def test_api_role_publishes_and_inspects_dead_letters_only(env: AclEnv) -> None:
    api = await env.role("api", "fp-api")
    publisher = KafkaGpsEventPublisher(
        bootstrap_servers=SASL_BOOTSTRAP,
        topic=env.gps,
        partitions=1,
        replication_factor=3,
        delivery_timeout_seconds=10,
        security=api,
        topic_policy=gps_topic_policy(env.settings),
    )
    event = gps_event()
    try:
        await publisher.start()  # verify-mode startup check: Describe + DescribeConfigs
        await publisher.publish(event)
    finally:
        await publisher.close()

    # DLQ inspection reader (group-less) may read dead letters...
    await env.role("gps-worker", "fp-gps-worker")
    dlq_record = DeadLetterRecord(
        topic=env.gps, partition=0, offset=0, timestamp_ms=None, key=None,
        payload=b"{}", error_type="schema_validation", error_message="acl test",
    )  # fmt: skip
    dead_letters = KafkaDeadLetterPublisher(
        bootstrap_servers=SASL_BOOTSTRAP,
        topic=env.gps_dlq,
        partitions=1,
        replication_factor=3,
        delivery_timeout_seconds=10,
        security=role_security("fp-gps-worker"),
        topic_policy=dlq_topic_policy(env.settings),
    )
    try:
        await dead_letters.start()
        await dead_letters.publish(dlq_record)
    finally:
        await dead_letters.close()
    reader = KafkaDlqPayloadReader(
        bootstrap_servers=SASL_BOOTSTRAP, timeout_seconds=15, security=api
    )
    envelope = json.loads(await reader.fetch(topic=env.gps_dlq, partition=0, offset=0))
    assert envelope["error"]["message"] == "acl test"

    # ...but never read GPS events, write dead letters, or administer topics.
    assert await denied_consume(api, env.gps, None)
    assert not await can_produce(api, env.gps_dlq)
    await assert_no_administration(api, env)


@pytest.mark.asyncio
async def test_gps_worker_role_consumes_in_its_group_and_dead_letters_only(env: AclEnv) -> None:
    api = await env.role("api", "fp-api")
    worker = await env.role("gps-worker", "fp-gps-worker")
    assert await can_produce(api, env.gps)

    # The worker's own startup check and consumer group work...
    await ensure_topic(
        bootstrap_servers=SASL_BOOTSTRAP, topic=env.gps, partitions=1, replication_factor=3,
        security=worker, policy=gps_topic_policy(env.settings),
    )  # fmt: skip
    records = await consume(worker, env.gps, env.settings.kafka_consumer_group_id)
    assert len(records) == 1
    assert await can_produce(worker, env.gps_dlq)

    # ...but not another group, the GPS topic as a producer, the evaluation DLQ,
    # or any administration.
    assert await denied_consume(worker, env.gps, env.settings.kafka_evaluation_consumer_group_id)
    assert await denied_consume(worker, env.gps, f"rogue.{uuid4().hex[:6]}")
    assert not await can_produce(worker, env.gps)
    assert not await can_produce(worker, env.eval_dlq)
    await assert_no_administration(worker, env)


@pytest.mark.asyncio
async def test_evaluation_worker_role_is_isolated_from_the_gps_worker(env: AclEnv) -> None:
    api = await env.role("api", "fp-api")
    evaluation = await env.role("evaluation-worker", "fp-evaluation-worker")
    assert await can_produce(api, env.gps)

    records = await consume(evaluation, env.gps, env.settings.kafka_evaluation_consumer_group_id)
    assert len(records) == 1
    assert await can_produce(evaluation, env.eval_dlq)

    assert await denied_consume(evaluation, env.gps, env.settings.kafka_consumer_group_id)
    assert not await can_produce(evaluation, env.gps_dlq)
    assert not await can_produce(evaluation, env.gps)
    await assert_no_administration(evaluation, env)


@pytest.mark.asyncio
async def test_dlq_replay_role_reads_dead_letters_and_republishes_only(env: AclEnv) -> None:
    gps_worker = await env.role("gps-worker", "fp-gps-worker")
    replay = await env.role("dlq-replay-worker", "fp-dlq-replay-worker")
    original = json.dumps({"event": "original"}).encode()
    assert await can_produce(gps_worker, env.gps_dlq)

    reader = KafkaDlqPayloadReader(
        bootstrap_servers=SASL_BOOTSTRAP, timeout_seconds=15, security=replay
    )
    assert await reader.fetch(topic=env.gps_dlq, partition=0, offset=0) == b"probe"
    publisher = KafkaDlqReplayPublisher(
        bootstrap_servers=SASL_BOOTSTRAP, delivery_timeout_seconds=10, security=replay
    )
    try:
        await publisher.start()
        await publisher.publish(topic=env.gps, key=b"k", payload=original, correlation_id=None)
    finally:
        await publisher.close()

    assert await denied_consume(replay, env.gps, None)
    assert await denied_consume(replay, env.gps, env.settings.kafka_consumer_group_id)
    assert not await can_produce(replay, env.gps_dlq)
    await assert_no_administration(replay, env)


@pytest.mark.asyncio
async def test_keda_role_reads_lag_but_never_records(env: AclEnv) -> None:
    api = await env.role("api", "fp-api")
    worker = await env.role("gps-worker", "fp-gps-worker")
    keda = await env.role("keda", "fp-keda")
    assert await can_produce(api, env.gps)
    assert await can_produce(api, env.gps)
    await consume(worker, env.gps, env.settings.kafka_consumer_group_id, minimum=1)

    # Lag = log end offset - committed offset, both visible to the KEDA role.
    admin = admin_client(keda)
    await admin.start()
    try:
        committed = await admin.list_consumer_group_offsets(
            env.settings.kafka_consumer_group_id, partitions=[TopicPartition(env.gps, 0)]
        )
    finally:
        await admin.close()
    assert committed[TopicPartition(env.gps, 0)].offset >= 1
    probe = AIOKafkaConsumer(bootstrap_servers=SASL_BOOTSTRAP, **keda.client_kwargs())
    await probe.start()
    try:
        end = await probe.end_offsets([TopicPartition(env.gps, 0)])
    finally:
        await probe.stop()
    assert end[TopicPartition(env.gps, 0)] == 2

    assert await denied_consume(keda, env.gps, None)
    assert not await can_produce(keda, env.gps)
    await assert_no_administration(keda, env)


@pytest.mark.asyncio
async def test_a_principal_without_acls_is_refused_everything(env: AclEnv) -> None:
    intruder = role_security("fp-intruder")
    assert await topic_error(intruder, env.gps) == TOPIC_AUTHORIZATION_FAILED
    assert not await can_produce(intruder, env.gps)
    assert await denied_consume(intruder, env.gps, None)
    assert await denied_consume(intruder, env.gps, env.settings.kafka_consumer_group_id)
    await assert_no_administration(intruder, env)


# ------------------------------------------- missing topics and ACL requirements
@pytest.mark.asyncio
async def test_runtime_roles_cannot_create_missing_topics(env: AclEnv) -> None:
    worker = await env.role("gps-worker", "fp-gps-worker")
    missing = f"acl.missing.{uuid4().hex[:8]}"
    try:
        # verify (staging/production): the role may not even describe a topic
        # outside its ACLs, so it learns nothing and creates nothing.
        with pytest.raises(TopicConfigurationError, match="TOPIC_AUTHORIZATION_FAILED"):
            await ensure_topic(
                bootstrap_servers=SASL_BOOTSTRAP, topic=missing, partitions=1,
                replication_factor=3, security=worker, mode="verify",
            )  # fmt: skip
        # reconcile with verify-mode ACLs: without Describe the broker does not
        # even reveal whether the topic exists, so nothing can be created.
        with pytest.raises(TopicConfigurationError, match="AUTHORIZATION_FAILED"):
            await ensure_topic(
                bootstrap_servers=SASL_BOOTSTRAP, topic=missing, partitions=1,
                replication_factor=3, security=worker, mode="reconcile",
            )  # fmt: skip
        assert (await describe_topic(missing))["error_code"] == 3  # still missing
    finally:
        await delete_secure_topics(missing)


@pytest.mark.asyncio
async def test_provisioning_without_the_topic_admin_role_is_refused(env: AclEnv) -> None:
    await env.role("gps-worker", "fp-gps-worker")
    other = env.settings.model_copy(
        update={
            "kafka_gps_topic": f"acl.prov.{uuid4().hex[:8]}",
            "kafka_sasl_username": "fp-gps-worker",
            "kafka_sasl_password": ROLE_PASSWORD,
        }
    )
    try:
        # Planning already fails: the role may not even describe the new topic.
        with pytest.raises(TopicConfigurationError, match="TOPIC_AUTHORIZATION_FAILED"):
            await kafka_topic_admin.run_topics(other, apply=True, approved=set())
        assert (await describe_topic(other.kafka_gps_topic))["error_code"] == 3
    finally:
        await delete_secure_topics(other.kafka_gps_topic)
