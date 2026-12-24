"""Unit tests for DLQ inspection, replay planning and transport helpers.

These tests never touch PostgreSQL or Kafka. They pin the parts of the
dead-letter contract that are easy to break accidentally: bounded payload
storage, envelope decoding/backward compatibility, redaction of list
responses, cursor validation, permission defaults and explicit confirmation.
"""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from app.core.exceptions import BadRequestError, InvalidQueryError
from app.infrastructure.kafka_consumer import KafkaDeadLetterPublisher
from app.infrastructure.kafka_dlq import (
    DlqPayloadUnavailableError,
    decode_dlq_payload,
)
from app.models.dlq import DlqMessage
from app.models.enums import (
    DlqFailureCategory,
    DlqMessageStatus,
    DlqReplayStatus,
)
from app.schemas.dlq import (
    DlqMessageSummary,
    DlqReplayCreate,
    DlqReplayQuery,
)
from app.security.permissions import ROLE_PERMISSIONS, Permission, Role
from app.services.dlq_inspection import decode_cursor, encode_cursor
from app.services.dlq_registry import (
    bounded_payload,
    classify_failure,
    sanitize_error_message,
)
from app.services.dlq_replay import _resolve_idempotency_key
from app.services.gps_consumer import DeadLetterRecord

NOW = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)


def _record(**overrides: object) -> DeadLetterRecord:
    values: dict[str, object] = {
        "topic": "gps.events",
        "partition": 2,
        "offset": 41,
        "timestamp_ms": 1_700_000_000_000,
        "key": str(uuid4()).encode("utf-8"),
        "payload": b'{"event_id": "a"}',
        "error_type": "invalid_schema",
        "error_message": "validation failed",
        "event_id": uuid4(),
    }
    values.update(overrides)
    return DeadLetterRecord(**values)  # type: ignore[arg-type]


def test_bounded_payload_inline_retains_digest() -> None:
    copy = bounded_payload(b"hello", max_bytes=5)

    assert copy.value == b"hello"
    assert copy.size == 5
    assert copy.stored is True
    assert copy.sha256 is not None and len(copy.sha256) == 64


def test_bounded_payload_oversized_is_referenced_only() -> None:
    copy = bounded_payload(b"0123456789", max_bytes=4)

    assert copy.value is None
    assert copy.size == 10
    assert copy.stored is False
    assert copy.sha256 is not None


def test_bounded_payload_missing_value() -> None:
    copy = bounded_payload(None, max_bytes=10)

    assert copy.value is None and copy.size == 0 and copy.sha256 is None
    assert copy.stored is False


@pytest.mark.parametrize(
    ("error_type", "consumer", "expected"),
    [
        ("invalid_json", "gps", DlqFailureCategory.INVALID_MESSAGE),
        ("invalid_schema", "gps", DlqFailureCategory.SCHEMA_VALIDATION),
        ("invalid_shipment", "gps", DlqFailureCategory.SCHEMA_VALIDATION),
        ("invalid_shipment", "evaluation", DlqFailureCategory.SCHEMA_VALIDATION),
        ("postgres_error", "gps", DlqFailureCategory.DATABASE),
        ("redis_error", "gps", DlqFailureCategory.REDIS),
        ("handler_error", "gps", DlqFailureCategory.HANDLER),
        ("handler_error", "evaluation", DlqFailureCategory.EVALUATION),
        ("weird", "gps", DlqFailureCategory.UNKNOWN),
    ],
)
def test_failure_categories_are_low_cardinality(
    error_type: str, consumer: str, expected: DlqFailureCategory
) -> None:
    assert classify_failure(error_type, consumer) is expected


def test_envelope_round_trips_utf8_payload() -> None:
    record = _record(payload=b'{"event_id": "x", "vehicle_id": "y"}')

    envelope = KafkaDeadLetterPublisher._envelope(record)

    assert decode_dlq_payload(envelope) == record.payload
    document = json.loads(envelope)
    assert document["original_topic"] == record.topic
    assert document["original_partition"] == record.partition
    assert document["original_offset"] == record.offset
    assert document["payload_encoding"] == "utf-8"


def test_error_summary_sanitizer_removes_url_and_query_credentials() -> None:
    message = sanitize_error_message(
        "could not reach postgresql://loader:hunter2@db:5432/fleet?password=swordfish&token=abc123"
    )

    assert "hunter2" not in message
    assert "swordfish" not in message
    assert "abc123" not in message
    assert "[redacted]" in message
    assert len(sanitize_error_message("x" * 5000)) == 500


def test_envelope_carries_registry_identity_and_attempts() -> None:
    message_id = uuid4()
    record = _record(attempts=3)

    envelope = KafkaDeadLetterPublisher._envelope(
        record,
        message_id=message_id,
        consumer="gps",
        consumer_group="fleetpulse-gps-processors",
    )

    document = json.loads(envelope)
    assert document["dlq_message_id"] == str(message_id)
    assert document["consumer"] == "gps"
    assert document["consumer_group"] == "fleetpulse-gps-processors"
    assert document["attempts"] == 3
    assert decode_dlq_payload(envelope) == record.payload


def test_envelope_without_registry_metadata_stays_backward_compatible() -> None:
    envelope = KafkaDeadLetterPublisher._envelope(_record())

    document = json.loads(envelope)
    assert document["dlq_message_id"] is None
    assert document["consumer"] is None
    assert document["consumer_group"] is None
    assert document["attempts"] == 1


def test_envelope_round_trips_binary_payload() -> None:
    record = _record(payload=b"\xff\xfe\x00binary")

    envelope = KafkaDeadLetterPublisher._envelope(record)

    assert decode_dlq_payload(envelope) == b"\xff\xfe\x00binary"
    assert json.loads(envelope)["payload_encoding"] == "base64"


def test_older_envelope_without_payload_is_tolerated() -> None:
    envelope = json.dumps({"event_id": None, "payload": None, "payload_encoding": None})

    assert decode_dlq_payload(envelope.encode()) == b""


def test_malformed_envelope_is_a_permanent_payload_error() -> None:
    with pytest.raises(DlqPayloadUnavailableError):
        decode_dlq_payload(b"not json")

    with pytest.raises(DlqPayloadUnavailableError):
        decode_dlq_payload(json.dumps({"payload": "%%%", "payload_encoding": "base64"}).encode())


def _message(**overrides: object) -> DlqMessage:
    values: dict[str, object] = {
        "id": uuid4(),
        "consumer": "gps",
        "consumer_group": "fleetpulse-gps",
        "original_topic": "gps.events",
        "original_partition": 0,
        "original_offset": 10,
        "original_timestamp_ms": 1,
        "original_key": b"secret-key",
        "dlq_topic": "gps.events.dlq",
        "dlq_partition": 0,
        "dlq_offset": 3,
        "dlq_timestamp_ms": 2,
        "event_id": uuid4(),
        "vehicle_id": None,
        "payload": b'{"private": "payload"}',
        "payload_size": 21,
        "payload_sha256": "a" * 64,
        "payload_stored": True,
        "payload_purged_at": None,
        "failure_category": DlqFailureCategory.HANDLER,
        "error_type": "handler_error",
        "error_message": "boom",
        "attempts": 1,
        "failure_count": 1,
        "status": DlqMessageStatus.REGISTERED,
        "replay_count": 0,
        "last_replayed_at": None,
        "quarantined_at": NOW,
        "last_failure_at": NOW,
        "registered_at": NOW,
        "discarded_at": None,
        "discard_reason": None,
    }
    values.update(overrides)
    return DlqMessage(**values)


def test_message_summary_never_exposes_payload_or_key() -> None:
    summary = DlqMessageSummary.from_message(_message())

    rendered = summary.model_dump_json()

    assert "private" not in rendered
    assert "payload" not in summary.model_dump()
    assert "original_key" not in summary.model_dump()
    assert summary.payload_size == 21
    assert summary.payload_stored is True


def test_cursor_round_trip_and_rejects_garbage() -> None:
    identifier = uuid4()

    cursor = encode_cursor(NOW, identifier)

    assert decode_cursor(cursor) == (NOW, identifier)
    assert decode_cursor(None) is None
    with pytest.raises(InvalidQueryError):
        decode_cursor("not-a-cursor")
    with pytest.raises(InvalidQueryError):
        decode_cursor(base64.urlsafe_b64encode(b"missing-separator").decode())


def test_replay_status_terminality() -> None:
    assert DlqReplayStatus.PUBLISHED.is_terminal
    assert DlqReplayStatus.COMPLETED.is_terminal
    assert DlqReplayStatus.FAILED.is_terminal
    assert DlqReplayStatus.CANCELLED.is_terminal
    assert not DlqReplayStatus.REQUESTED.is_terminal
    assert not DlqReplayStatus.PUBLISHING.is_terminal
    assert DlqReplayStatus.PROCESSING.is_active


def test_roles_follow_default_deny_for_dlq() -> None:
    assert ROLE_PERMISSIONS[Role.VIEWER].isdisjoint(
        {Permission.DLQ_READ, Permission.DLQ_REPLAY, Permission.DLQ_MANAGE}
    )
    assert ROLE_PERMISSIONS[Role.ALERT_OPERATOR].isdisjoint(
        {Permission.DLQ_READ, Permission.DLQ_REPLAY, Permission.DLQ_MANAGE}
    )
    admin = ROLE_PERMISSIONS[Role.FLEET_ADMIN]
    assert {Permission.DLQ_READ, Permission.DLQ_MANAGE} <= admin
    assert Permission.DLQ_INSPECT_PAYLOAD not in admin
    operator = ROLE_PERMISSIONS[Role.REPLAY_OPERATOR]
    assert {
        Permission.DLQ_READ,
        Permission.DLQ_INSPECT_PAYLOAD,
        Permission.DLQ_REPLAY,
    } <= operator
    assert Permission.DLQ_MANAGE not in operator


def test_replay_requires_explicit_confirmation_unless_dry_run() -> None:
    with pytest.raises(ValueError):
        DlqReplayCreate()

    assert DlqReplayCreate(dry_run=True).confirm is False
    assert DlqReplayCreate(confirm=True).confirm is True


def test_idempotency_key_comes_from_header_or_body_and_must_match() -> None:
    assert _resolve_idempotency_key(None, "abc-123456") == "abc-123456"
    assert _resolve_idempotency_key("abc-123456", None) == "abc-123456"
    assert _resolve_idempotency_key("abc-123456", "abc-123456") == "abc-123456"

    with pytest.raises(BadRequestError):
        _resolve_idempotency_key("abc-123456", "different-key")
    with pytest.raises(BadRequestError):
        _resolve_idempotency_key(None, None)
    with pytest.raises(BadRequestError):
        _resolve_idempotency_key(None, "short")
    with pytest.raises(BadRequestError):
        _resolve_idempotency_key(None, "x" * 129)


def test_replay_query_defaults_to_newest_first_page() -> None:
    query = DlqReplayQuery()

    assert query.limit == 20
    assert query.cursor is None
    assert query.message_id is None
