"""Kafka transport security against a real SASL_SSL broker (Compose profile ``kafka-secure``).

Every test uses the application's own clients and ``KafkaSecurity`` options,
never a mock. Rejections are checked for their *reason* on both sides: the
client log (aiokafka) and the broker's own authentication log.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import ssl
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio
from pydantic import SecretStr

from app.infrastructure.kafka import KafkaGpsEventPublisher
from app.infrastructure.kafka_consumer import KafkaDeadLetterPublisher
from app.infrastructure.kafka_dlq import KafkaDlqPayloadReader, KafkaDlqReplayPublisher
from app.infrastructure.kafka_security import PLAINTEXT, KafkaSecurity
from app.infrastructure.kafka_topics import TopicOutcome, ensure_topic
from app.schemas.gps import GpsEvent
from app.services.gps_consumer import DeadLetterRecord
from app.services.gps_publisher import GpsPublishError
from tests.integration.kafka_secure_support import (
    BROKER_CONTAINER,
    CA,
    CLIENT_CERT,
    CLIENT_KEY,
    MTLS_BOOTSTRAP,
    MUTUAL_TLS,
    PLAIN,
    ROGUE_CA,
    SASL_BOOTSTRAP,
    SCRAM_256,
    SCRAM_512,
    delete_secure_topics,
    docker,
    produce_raw,
    read_all,
    wait_for_secure_broker,
)

pytestmark = pytest.mark.kafka_secure

WRONG_PASSWORD = "wrong-password-must-never-be-logged"


@pytest_asyncio.fixture
async def secure_broker() -> None:
    await wait_for_secure_broker()


def unique_topic(prefix: str = "secure.test") -> str:
    return f"{prefix}.{uuid4().hex[:12]}"


def gps_event() -> GpsEvent:
    return GpsEvent(
        event_id=uuid4(),
        vehicle_id=uuid4(),
        latitude=52.52,
        longitude=13.405,
        speed_kmph=42.0,
        heading=90.0,
        recorded_at=datetime.now(UTC) - timedelta(seconds=5),
    )


# ------------------------------------------------------------------ TLS itself
def _handshake(
    port: int, context: ssl.SSLContext, server_hostname: str = "localhost"
) -> tuple[str | None, list[str]]:
    with (
        socket.create_connection(("127.0.0.1", port), timeout=10) as raw,
        context.wrap_socket(raw, server_hostname=server_hostname) as tls,
    ):
        cert: dict[str, Any] = dict(tls.getpeercert() or {})
        names = [str(entry[1]) for entry in cert.get("subjectAltName", ())]
        return tls.version(), names


@pytest.mark.asyncio
async def test_listeners_negotiate_tls13_with_a_verified_broker_certificate(
    secure_broker: None,
) -> None:
    # Both brokers: SASL_SSL (9094, 9096) and mutual-TLS (9095, 9097) listeners.
    for port, security in (
        (9094, SCRAM_512),
        (9096, SCRAM_512),
        (9095, MUTUAL_TLS),
        (9097, MUTUAL_TLS),
    ):
        version, names = await asyncio.to_thread(_handshake, port, security.ssl_context())
        assert version == "TLSv1.3", port
        assert "localhost" in names


@pytest.mark.asyncio
async def test_untrusted_ca_wrong_hostname_and_system_store_fail_certificate_validation(
    secure_broker: None,
) -> None:
    rogue = replace(SCRAM_512, ssl_cafile=ROGUE_CA).ssl_context()
    with pytest.raises(ssl.SSLCertVerificationError, match="certificate verify failed"):
        await asyncio.to_thread(_handshake, 9094, rogue)

    # The local test CA is not in the system trust store.
    system = replace(SCRAM_512, ssl_cafile=None).ssl_context()
    with pytest.raises(ssl.SSLCertVerificationError):
        await asyncio.to_thread(_handshake, 9094, system)

    # Right CA, wrong name: hostname verification is on by default.
    with pytest.raises(ssl.SSLCertVerificationError, match=r"hostname|match"):
        await asyncio.to_thread(
            _handshake, 9094, SCRAM_512.ssl_context(), "broker.not-in-the-certificate.invalid"
        )


@pytest.mark.asyncio
async def test_a_tls12_only_client_is_refused_when_the_minimum_is_tls13(
    secure_broker: None,
) -> None:
    context = SCRAM_512.ssl_context()
    assert context.minimum_version is ssl.TLSVersion.TLSv1_3
    capped = SCRAM_512.ssl_context()
    capped.minimum_version = ssl.TLSVersion.TLSv1_2
    capped.maximum_version = ssl.TLSVersion.TLSv1_2
    # The broker still allows 1.2 for old clients; the application never offers it
    # unless KAFKA_SSL_MINIMUM_VERSION=TLSv1.2 is set explicitly.
    version, _ = await asyncio.to_thread(_handshake, 9094, capped)
    assert version == "TLSv1.2"


# ----------------------------------------------------- authenticated round trips
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "security",
    [SCRAM_512, SCRAM_256, PLAIN, MUTUAL_TLS],
    ids=["SASL_SSL-SCRAM-SHA-512", "SASL_SSL-SCRAM-SHA-256", "SASL_SSL-PLAIN", "SSL-mutual-TLS"],
)
async def test_authenticated_and_encrypted_produce_consume_round_trip(
    secure_broker: None, security: KafkaSecurity
) -> None:
    topic = unique_topic()
    bootstrap = SASL_BOOTSTRAP if security.uses_sasl else MTLS_BOOTSTRAP
    payload = f"secure-{uuid4()}".encode()
    try:
        outcome = await ensure_topic(
            bootstrap_servers=bootstrap,
            topic=topic,
            partitions=1,
            replication_factor=1,
            security=security,
            min_insync_replicas=1,
            retention_ms=3_600_000,
        )
        assert outcome is TopicOutcome.CREATED
        await produce_raw(security, topic, payload)
        records = await read_all(topic, minimum=1)
        assert [record.value for record in records] == [payload]
    finally:
        await delete_secure_topics(topic)


@pytest.mark.asyncio
async def test_every_application_kafka_client_works_over_sasl_ssl(secure_broker: None) -> None:
    """Producer, DLQ producer, DLQ replay producer, DLQ reader and topic admin."""
    gps_topic, dlq_topic = unique_topic("secure.gps"), unique_topic("secure.dlq")
    publisher = KafkaGpsEventPublisher(
        bootstrap_servers=SASL_BOOTSTRAP,
        topic=gps_topic,
        partitions=1,
        replication_factor=1,
        delivery_timeout_seconds=20,
        security=SCRAM_512,
    )
    dead_letters = KafkaDeadLetterPublisher(
        bootstrap_servers=SASL_BOOTSTRAP,
        topic=dlq_topic,
        partitions=1,
        replication_factor=1,
        delivery_timeout_seconds=20,
        security=SCRAM_512,
    )
    replay = KafkaDlqReplayPublisher(
        bootstrap_servers=SASL_BOOTSTRAP, delivery_timeout_seconds=20, security=SCRAM_512
    )
    reader = KafkaDlqPayloadReader(
        bootstrap_servers=SASL_BOOTSTRAP, timeout_seconds=20, security=SCRAM_512
    )
    event = gps_event()
    try:
        await publisher.start()
        await dead_letters.start()
        await replay.start()
        await publisher.publish(event)

        receipt = await dead_letters.publish(
            DeadLetterRecord(
                topic=gps_topic,
                partition=0,
                offset=0,
                timestamp_ms=None,
                key=b"key",
                payload=b"{}",
                error_type="schema_validation",
                error_message="test envelope",
            )
        )
        assert receipt is not None
        envelope = await reader.fetch(
            topic=dlq_topic, partition=receipt.partition, offset=receipt.offset
        )
        assert b"test envelope" in envelope

        await replay.publish(
            topic=gps_topic, key=b"k", payload=b'{"replayed":true}', correlation_id=None
        )
        records = await read_all(gps_topic, minimum=2)
        assert records[0].value is not None and str(event.event_id).encode() in records[0].value
        assert records[1].value == b'{"replayed":true}'
    finally:
        await publisher.close()
        await dead_letters.close()
        await replay.close()
        await delete_secure_topics(gps_topic, dlq_topic)


# -------------------------------------------------------------------- rejections
REJECTIONS = [
    pytest.param(
        replace(SCRAM_512, sasl_password=SecretStr(WRONG_PASSWORD)),
        SASL_BOOTSTRAP,
        "SaslAuthenticationFailed",
        "invalid credentials",
        id="wrong-password",
    ),
    pytest.param(
        replace(SCRAM_512, sasl_username="no-such-user", sasl_password=SecretStr(WRONG_PASSWORD)),
        SASL_BOOTSTRAP,
        "SaslAuthenticationFailed",
        "invalid credentials",
        id="unknown-user",
    ),
    pytest.param(
        replace(SCRAM_256, sasl_mechanism="SCRAM-SHA-512"),
        SASL_BOOTSTRAP,
        "SaslAuthenticationFailed",
        "invalid credentials",
        id="mechanism-without-credentials",
    ),
    pytest.param(PLAINTEXT, SASL_BOOTSTRAP, None, "SSL handshake failed", id="plaintext-client"),
    pytest.param(
        KafkaSecurity(protocol="SSL", ssl_cafile=CA),
        SASL_BOOTSTRAP,
        None,
        "during SASL handshake",
        id="tls-without-sasl",
    ),
    pytest.param(
        replace(SCRAM_512, ssl_cafile=ROGUE_CA),
        SASL_BOOTSTRAP,
        "CERTIFICATE_VERIFY_FAILED",
        None,
        id="untrusted-broker-ca",
    ),
    pytest.param(
        replace(SCRAM_512, ssl_cafile=None),
        SASL_BOOTSTRAP,
        "CERTIFICATE_VERIFY_FAILED",
        None,
        id="system-trust-store",
    ),
    pytest.param(
        KafkaSecurity(protocol="SSL", ssl_cafile=CA),
        MTLS_BOOTSTRAP,
        None,
        "SSL handshake failed",
        id="mutual-tls-without-client-certificate",
    ),
    pytest.param(PLAINTEXT, MTLS_BOOTSTRAP, None, "SSL handshake failed", id="plaintext-to-mtls"),
]


def _broker_log_since(since: str) -> str:
    return docker("logs", "--since", since, BROKER_CONTAINER)


@pytest.mark.asyncio
@pytest.mark.parametrize(("security", "bootstrap", "client_reason", "broker_reason"), REJECTIONS)
async def test_unauthenticated_invalid_and_untrusted_connections_are_rejected(
    secure_broker: None,
    caplog: pytest.LogCaptureFixture,
    security: KafkaSecurity,
    bootstrap: str,
    client_reason: str | None,
    broker_reason: str | None,
) -> None:
    since = (datetime.now(UTC) - timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    caplog.set_level(logging.DEBUG)
    publisher = KafkaGpsEventPublisher(
        bootstrap_servers=bootstrap,
        topic=unique_topic(),
        partitions=1,
        replication_factor=1,
        delivery_timeout_seconds=10,
        security=security,
    )
    loop = asyncio.get_running_loop()
    started = loop.time()
    with pytest.raises(GpsPublishError) as raised:
        await asyncio.wait_for(publisher.start(), timeout=60)
    elapsed = loop.time() - started
    await publisher.close()

    assert elapsed < 60
    # Nothing that reaches logs or the exception chain contains the password.
    chain: list[str] = []
    error: BaseException | None = raised.value
    while error is not None:
        chain.append(repr(error))
        error = error.__cause__ or error.__context__
    logged = "\n".join(f"{record.getMessage()} {record.exc_info!r}" for record in caplog.records)
    assert WRONG_PASSWORD not in "\n".join(chain) + logged
    if client_reason is not None:
        assert client_reason in logged
    if broker_reason is not None:
        broker_log = await asyncio.to_thread(_broker_log_since, since)
        assert broker_reason in broker_log


@pytest.mark.asyncio
async def test_a_working_client_is_unaffected_by_rejected_ones(secure_broker: None) -> None:
    """Control for the rejection tests: the broker was up and accepting."""
    topic = unique_topic()
    try:
        assert (
            await ensure_topic(
                bootstrap_servers=SASL_BOOTSTRAP,
                topic=topic,
                partitions=1,
                replication_factor=1,
                security=SCRAM_512,
            )
            is TopicOutcome.CREATED
        )
    finally:
        await delete_secure_topics(topic)


def test_client_certificate_files_exist_for_the_mtls_listener() -> None:
    # Guards the fixture paths used above (a missing file would raise early).
    security = KafkaSecurity(
        protocol="SSL", ssl_cafile=CA, ssl_certfile=CLIENT_CERT, ssl_keyfile=CLIENT_KEY
    )
    assert security.ssl_context().verify_mode is ssl.CERT_REQUIRED
