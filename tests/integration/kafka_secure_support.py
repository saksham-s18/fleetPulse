"""Helpers for tests against the local SASL_SSL broker (Compose profile ``kafka-secure``).

Start the three-broker cluster (ACL authorization enabled) with::

    docker compose --profile kafka-secure up -d --wait kafka-secure kafka-secure-2 kafka-secure-3
    docker compose --profile kafka-secure run --rm kafka-secure-init

The credentials below are the published, LOCAL TESTING ONLY values of
``ops/kafka-secure``. Tests fail (they do not skip) when the broker is absent,
like every other integration suite.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.admin.config_resource import ConfigResource, ConfigResourceType
from aiokafka.errors import KafkaError
from aiokafka.protocol.admin import DescribeConfigsRequest
from pydantic import SecretStr

from app.core.config import Settings, get_settings
from app.infrastructure.kafka_acls import AclRule, kafka_acls_arguments
from app.infrastructure.kafka_security import KafkaSecurity

ROOT = Path(__file__).resolve().parents[2]
CERTS = ROOT / "ops" / "kafka-secure" / "certs"
CA = str(CERTS / "ca.crt")
ROGUE_CA = str(CERTS / "rogue-ca.crt")
CLIENT_CERT = str(CERTS / "client.crt")
CLIENT_KEY = str(CERTS / "client.key")

SASL_BOOTSTRAP = "localhost:9094"
MTLS_BOOTSTRAP = "localhost:9095"
BROKER_CONTAINER = "fleetpulse-kafka-secure"  # node 1: broker + KRaft controller
BROKER_2_CONTAINER = "fleetpulse-kafka-secure-2"  # node 2: broker only
BROKER_3_CONTAINER = "fleetpulse-kafka-secure-3"  # node 3: broker only
BROKERS = 3

SCRAM_512 = KafkaSecurity(
    protocol="SASL_SSL",
    sasl_mechanism="SCRAM-SHA-512",
    sasl_username="fleetpulse",
    sasl_password=SecretStr("local-test-scram-only"),
    ssl_cafile=CA,
)
SCRAM_256 = replace(
    SCRAM_512,
    sasl_mechanism="SCRAM-SHA-256",
    sasl_username="fleetpulse-256",
    sasl_password=SecretStr("local-test-scram256-only"),
)
PLAIN = replace(
    SCRAM_512,
    sasl_mechanism="PLAIN",
    sasl_username="fleetpulse-plain",
    sasl_password=SecretStr("local-test-plain-only"),
)
ADMIN = replace(
    SCRAM_512,
    sasl_mechanism="PLAIN",
    sasl_username="admin",
    sasl_password=SecretStr("local-test-admin-only"),
)
MUTUAL_TLS = KafkaSecurity(
    protocol="SSL", ssl_cafile=CA, ssl_certfile=CLIENT_CERT, ssl_keyfile=CLIENT_KEY
)
#: Role principals created by init-scram.sh with NO permissions of their own.
ROLE_PASSWORD = SecretStr("local-test-role-only")


def role_security(user: str) -> KafkaSecurity:
    return replace(SCRAM_512, sasl_username=user, sasl_password=ROLE_PASSWORD)


#: Client timeouts for connections that are expected to fail.
FAST_FAIL = {"request_timeout_ms": 5_000, "retry_backoff_ms": 200}


def secure_settings(**update: Any) -> Settings:
    """Application settings pointed at the SASL_SSL broker with SCRAM-SHA-512."""
    values: dict[str, Any] = {
        "kafka_bootstrap_servers": SASL_BOOTSTRAP,
        "kafka_security_protocol": "SASL_SSL",
        "kafka_sasl_mechanism": "SCRAM-SHA-512",
        "kafka_sasl_username": "fleetpulse",
        "kafka_sasl_password": SecretStr("local-test-scram-only"),
        "kafka_ssl_cafile": CA,
        "kafka_gps_replication_factor": 1,
        "kafka_min_insync_replicas": 1,
    }
    values.update(update)
    return get_settings().model_copy(update=values)


async def wait_for_secure_broker(timeout_seconds: float = 90.0) -> None:
    """Wait until SCRAM authentication works and all brokers are registered."""
    if not Path(CA).is_file():
        raise AssertionError(
            "kafka-secure certificates are missing: run "
            "'docker compose --profile kafka-secure up -d --wait kafka-secure'"
        )
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    last: BaseException | None = None
    while asyncio.get_running_loop().time() < deadline:
        admin = AIOKafkaAdminClient(
            bootstrap_servers=SASL_BOOTSTRAP, **SCRAM_512.client_kwargs(), **FAST_FAIL
        )
        try:
            await asyncio.wait_for(admin.start(), timeout=10)
            cluster = await admin.describe_cluster()
            if len(cluster.get("brokers") or []) >= BROKERS:
                return
            last = RuntimeError(f"{len(cluster.get('brokers') or [])} broker(s) registered")
        except (KafkaError, OSError, TimeoutError) as exc:
            last = exc
        finally:
            with contextlib.suppress(Exception):
                await admin.close()
        await asyncio.sleep(2)
    raise AssertionError(
        "the three-broker kafka-secure cluster is not ready with SCRAM credentials "
        f"({type(last).__name__}: {last}); start it and run kafka-secure-init"
    )


def admin_client(security: KafkaSecurity = ADMIN) -> AIOKafkaAdminClient:
    return AIOKafkaAdminClient(bootstrap_servers=SASL_BOOTSTRAP, **security.client_kwargs())


async def topic_configs(topic: str) -> dict[str, tuple[str | None, int]]:
    """``name -> (value, config_source)`` as reported by DescribeConfigs."""
    admin = admin_client()
    await admin.start()
    try:
        responses = await admin.describe_configs([ConfigResource(ConfigResourceType.TOPIC, topic)])
    finally:
        await admin.close()
    result: dict[str, tuple[str | None, int]] = {}
    for response in responses:
        for resource in response.to_object()["resources"]:
            for entry in resource["config_entries"]:
                result[entry["config_names"]] = (entry["config_value"], entry["config_source"])
    return result


async def alter_topic(topic: str, configs: dict[str, str]) -> None:
    """Non-incremental AlterConfigs, exactly like an operator running kafka-configs.

    Returns when every broker has applied it: whoever reads next asks any of them.
    """
    admin = admin_client()
    await admin.start()
    try:
        responses = await admin.alter_configs(
            [ConfigResource(ConfigResourceType.TOPIC, topic, configs=configs)]
        )
        for response in responses:
            for resource in response.to_object()["resources"]:
                assert resource["error_code"] == 0, resource
        async with asyncio.timeout(60):
            while any(found != configs for found in await _overrides_by_broker(admin, topic)):
                await asyncio.sleep(0.1)
    finally:
        await admin.close()


async def _overrides_by_broker(admin: AIOKafkaAdminClient, topic: str) -> list[dict[str, str]]:
    nodes = [broker["node_id"] for broker in (await admin.describe_cluster())["brokers"]]
    request = DescribeConfigsRequest([(ConfigResourceType.TOPIC, topic, None)])
    answers = await asyncio.gather(*(admin._send_request(request, node) for node in nodes))
    return [
        {
            entry["config_names"]: entry["config_value"]
            for resource in answer.to_object()["resources"]
            for entry in resource["config_entries"]
            if entry["config_source"] == 1  # DYNAMIC_TOPIC_CONFIG
        }
        for answer in answers
    ]


async def overrides_by_broker(topic: str) -> list[dict[str, str]]:
    """The topic's own settings, as each broker of the cluster reports them."""
    admin = admin_client()
    await admin.start()
    try:
        return await _overrides_by_broker(admin, topic)
    finally:
        await admin.close()


async def describe_topic(topic: str) -> dict[str, Any]:
    admin = admin_client()
    await admin.start()
    try:
        described = await admin.describe_topics([topic])
    finally:
        await admin.close()
    return dict(described[0])


async def delete_secure_topics(*topics: str) -> None:
    admin = admin_client()
    try:
        await admin.start()
        for topic in topics:
            with contextlib.suppress(KafkaError):
                await admin.delete_topics([topic])
    finally:
        await admin.close()


async def end_offsets(topic: str, partitions: int) -> dict[int, int]:
    consumer = AIOKafkaConsumer(bootstrap_servers=SASL_BOOTSTRAP, **SCRAM_512.client_kwargs())
    await consumer.start()
    try:
        tps = [TopicPartition(topic, partition) for partition in range(partitions)]
        offsets = await consumer.end_offsets(tps)
    finally:
        await consumer.stop()
    return {tp.partition: offset for tp, offset in offsets.items()}


async def read_all(
    topic: str, *, minimum: int, timeout_seconds: float = 20.0, settle_seconds: float = 2.0
) -> list[Any]:
    """Read every record of ``topic`` (at least ``minimum``) without a group."""
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=SASL_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=None,
        **SCRAM_512.client_kwargs(),
    )
    await consumer.start()
    records: list[Any] = []
    loop = asyncio.get_running_loop()
    try:
        deadline = loop.time() + timeout_seconds
        quiet_until: float | None = None
        while loop.time() < deadline:
            batch = await consumer.getmany(timeout_ms=500)
            got = [record for records in batch.values() for record in records]
            records.extend(got)
            if len(records) >= minimum:
                if got or quiet_until is None:
                    quiet_until = loop.time() + settle_seconds
                elif loop.time() >= quiet_until:
                    break
    finally:
        await consumer.stop()
    assert len(records) >= minimum, f"expected {minimum} records on {topic}, got {len(records)}"
    return records


async def produce_raw(security: KafkaSecurity, topic: str, value: bytes) -> None:
    producer = AIOKafkaProducer(
        bootstrap_servers=SASL_BOOTSTRAP if security.uses_sasl else MTLS_BOOTSTRAP,
        acks="all",
        enable_idempotence=True,
        **security.client_kwargs(),
    )
    await producer.start()
    try:
        await producer.send_and_wait(topic, value=value)
    finally:
        await producer.stop()


def event_ids(records: list[Any]) -> list[str]:
    return [json.loads(record.value)["event_id"] for record in records]


# --------------------------------------------------------------- broker control
def docker(*args: str, timeout: float = 120.0) -> str:
    completed = subprocess.run(
        ["docker", *args], capture_output=True, text=True, timeout=timeout, check=True
    )
    return completed.stdout.strip()


async def stop_broker() -> None:
    await asyncio.to_thread(docker, "stop", "-t", "10", BROKER_CONTAINER)


async def start_broker() -> None:
    await asyncio.to_thread(docker, "start", BROKER_CONTAINER)
    await wait_for_secure_broker(timeout_seconds=120.0)


async def restart_broker() -> None:
    await asyncio.to_thread(docker, "restart", "-t", "10", BROKER_CONTAINER)
    await wait_for_secure_broker(timeout_seconds=120.0)


async def stop_broker_2() -> None:
    """Gracefully stop node 2: controlled shutdown removes it from every ISR."""
    await asyncio.to_thread(docker, "stop", "-t", "30", BROKER_2_CONTAINER)


async def start_broker_2() -> None:
    await asyncio.to_thread(docker, "start", BROKER_2_CONTAINER)
    await wait_for_secure_broker(timeout_seconds=120.0)


async def stop_broker_3() -> None:
    await asyncio.to_thread(docker, "stop", "-t", "30", BROKER_3_CONTAINER)


async def start_followers() -> None:
    """Start nodes 2 and 3 (idempotent) and wait until all brokers are back."""
    await asyncio.to_thread(docker, "start", BROKER_2_CONTAINER, BROKER_3_CONTAINER)
    await wait_for_secure_broker(timeout_seconds=120.0)


# ------------------------------------------------------------------------ ACLs
def _kafka_acls(arguments: list[list[str]]) -> None:
    if not arguments:
        return
    tool = (
        "/opt/kafka/bin/kafka-acls.sh --bootstrap-server kafka-secure:19094 "
        "--command-config /mnt/kafka-secure/admin.properties "
    )
    script = " && ".join(tool + " ".join(f"'{a}'" for a in args) for args in arguments)
    docker("exec", BROKER_CONTAINER, "bash", "-c", script + " > /dev/null", timeout=180)


async def grant(principal: str, rules: list[AclRule]) -> None:
    """Add exactly ``rules`` for ``principal`` (as an administrator would)."""
    await asyncio.to_thread(_kafka_acls, kafka_acls_arguments(principal, rules))


async def revoke(principal: str, rules: list[AclRule]) -> None:
    removals = [
        ["--remove", "--force", *args[1:]] for args in kafka_acls_arguments(principal, rules)
    ]
    await asyncio.to_thread(_kafka_acls, removals)


async def wait_for_isr(topic: str, size: int, timeout_seconds: float = 90.0) -> None:
    """Wait until every partition of ``topic`` has exactly ``size`` in-sync replicas."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    while True:
        with contextlib.suppress(KafkaError, OSError):
            partitions = (await describe_topic(topic)).get("partitions") or []
            if partitions and all(len(p.get("isr") or []) == size for p in partitions):
                return
        if loop.time() > deadline:
            raise AssertionError(f"{topic} did not reach {size} in-sync replicas")
        await asyncio.sleep(1)
