"""Durable registry for dead-letter messages.

The registry is written from the same worker that owns the Kafka consumer. It
is deliberately transport-neutral: :class:`DlqMessageRegistry` receives the
already parsed :class:`~app.services.gps_consumer.DeadLetterRecord` and stores
the metadata an operator needs to inspect and replay the message.

Two invariants matter:

- the registry row is committed *before* the DLQ publication is acknowledged,
  so a normal publish never leaves a Kafka envelope that no operator can find;
- the row identity is the original record coordinates, so retrying an
  ambiguous publication updates one row instead of creating duplicates.

The registry is not the durability boundary. If PostgreSQL is unavailable when
a message is quarantined (for example because PostgreSQL is the failing
dependency), the publisher still writes the envelope to Kafka and commits the
offset; it increments ``fleetpulse_dlq_registry_degraded_total`` and logs the
gap. The Kafka envelope remains the durable copy and can be inspected directly;
the API simply cannot list that record until it is reconciled.

Payloads are stored inline only up to ``max_payload_bytes``. Larger payloads
remain only in the Kafka DLQ envelope and are fetched by their broker
coordinates when an authorized operator asks for them or when replay needs
them.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from sqlalchemy import DateTime, ScalarSelect, case, func, literal, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import InstrumentedAttribute

from app.core.context import get_correlation_id
from app.core.exceptions import FleetPulseError
from app.models.dlq import DlqMessage, DlqReplay
from app.models.enums import DlqFailureCategory, DlqMessageStatus
from app.observability.metrics import DLQ_MESSAGES_REGISTERED
from app.services.gps_consumer import (
    DeadLetterPublishError,
    DeadLetterReceipt,
    DeadLetterRecord,
)
from app.services.transactions import commit_session

logger = logging.getLogger(__name__)

_EVENT_ID_FIELD = "event_id"
_VEHICLE_ID_FIELD = "vehicle_id"

# Credentials embedded in a URL or in common query parameters are replaced
# before an error summary is persisted. The registry is operator-visible, so it
# must never become a second copy of a credential that leaked into a driver
# exception.
_URL_CREDENTIALS = re.compile(r"(?i)([a-z][a-z0-9+.\-]*://)[^/@\s]+@")
_QUERY_CREDENTIALS = re.compile(
    r"(?i)([?&](?:password|passwd|pwd|token|secret|api_key|apikey)=)[^&\s]+"
)
_MAX_ERROR_LENGTH = 500


def sanitize_error_message(message: str) -> str:
    """Return a bounded error summary without URL/userinfo or query secrets."""
    cleaned = _URL_CREDENTIALS.sub(r"\1[redacted]@", message)
    cleaned = _QUERY_CREDENTIALS.sub(r"\1[redacted]", cleaned)
    return cleaned[:_MAX_ERROR_LENGTH]


def classify_failure(error_type: str, consumer: str) -> DlqFailureCategory:
    """Map a transport-neutral error type onto a low-cardinality category."""
    lowered = error_type.lower()
    if lowered == "invalid_json":
        return DlqFailureCategory.INVALID_MESSAGE
    if lowered in ("invalid_schema", "invalid_event_time", "invalid_speed", "invalid_shipment"):
        # Event-time, speed and shipment violations are contract violations
        # too; the precise reason stays in ``error_type``.
        return DlqFailureCategory.SCHEMA_VALIDATION
    if "postgres" in lowered or "database" in lowered or "sqlalchemy" in lowered:
        return DlqFailureCategory.DATABASE
    if "redis" in lowered:
        return DlqFailureCategory.REDIS
    if consumer == "evaluation" or "evaluation" in lowered:
        return DlqFailureCategory.EVALUATION
    if "handler" in lowered:
        return DlqFailureCategory.HANDLER
    return DlqFailureCategory.UNKNOWN


def _uuid_or_none(value: object) -> UUID | None:
    if isinstance(value, UUID):
        return value
    if not isinstance(value, str):
        return None
    try:
        return UUID(value)
    except ValueError:
        return None


def _existing(column: InstrumentedAttribute[UUID], value: UUID | None) -> ScalarSelect[UUID] | None:
    """``value`` if a row with that id exists at insert time, else ``NULL``."""
    if value is None:
        return None
    return select(column).where(column == value).scalar_subquery()


def _identifiers(record: DeadLetterRecord) -> tuple[UUID | None, UUID | None]:
    """Best-effort event and vehicle ids without trusting malformed payloads."""
    event_id = record.event_id
    vehicle_id: UUID | None = None

    if record.key is not None:
        try:
            vehicle_id = UUID(record.key.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            vehicle_id = None

    if record.payload is not None and (event_id is None or vehicle_id is None):
        try:
            document = json.loads(record.payload)
        except (UnicodeDecodeError, json.JSONDecodeError):
            document = None
        if isinstance(document, dict):
            if event_id is None:
                event_id = _uuid_or_none(document.get(_EVENT_ID_FIELD))
            if vehicle_id is None:
                vehicle_id = _uuid_or_none(document.get(_VEHICLE_ID_FIELD))
    return event_id, vehicle_id


@dataclass(frozen=True, slots=True)
class _PayloadCopy:
    value: bytes | None
    size: int
    sha256: str | None
    stored: bool


def bounded_payload(payload: bytes | None, max_bytes: int) -> _PayloadCopy:
    """Return the inline copy and digest metadata for ``payload``."""
    if payload is None:
        return _PayloadCopy(value=None, size=0, sha256=None, stored=False)
    digest = hashlib.sha256(payload).hexdigest()
    if len(payload) > max_bytes:
        return _PayloadCopy(value=None, size=len(payload), sha256=digest, stored=False)
    return _PayloadCopy(value=payload, size=len(payload), sha256=digest, stored=True)


class DlqRegistrar(Protocol):
    """Sink used by the Kafka DLQ publisher to persist registry rows."""

    async def record_pending(
        self,
        record: DeadLetterRecord,
        *,
        consumer: str,
        consumer_group: str,
    ) -> UUID | None:
        """Commit a pending row before the broker publication."""
        ...

    async def record_published(
        self,
        message_id: UUID | None,
        receipt: DeadLetterReceipt | None,
    ) -> None:
        """Attach the acknowledged DLQ coordinates to the pending row."""
        ...

    async def record_failure(self, message_id: UUID | None) -> None:
        """Record that this publication attempt did not get an acknowledgement."""
        ...


class DlqMessageRegistry:
    """PostgreSQL implementation of :class:`DlqRegistrar`."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        max_payload_bytes: int,
    ) -> None:
        if max_payload_bytes < 1:
            raise ValueError("max_payload_bytes must be positive")
        self._session_factory = session_factory
        self._max_payload_bytes = max_payload_bytes

    async def record_pending(
        self,
        record: DeadLetterRecord,
        *,
        consumer: str,
        consumer_group: str,
    ) -> UUID | None:
        event_id, vehicle_id = _identifiers(record)
        copy = bounded_payload(record.payload, self._max_payload_bytes)
        category = classify_failure(record.error_type, consumer)
        observed_attempts = max(1, record.attempts)
        values = {
            "consumer": consumer,
            "consumer_group": consumer_group,
            "original_topic": record.topic,
            "original_partition": record.partition,
            "original_offset": record.offset,
            "original_timestamp_ms": record.timestamp_ms,
            "original_key": record.key,
            "event_id": event_id,
            "vehicle_id": vehicle_id,
            "payload": copy.value,
            "payload_size": copy.size,
            "payload_sha256": copy.sha256,
            "payload_stored": copy.stored,
            "failure_category": category,
            "error_type": record.error_type[:64],
            "error_message": sanitize_error_message(record.error_message),
            "attempts": observed_attempts,
            "failure_count": 1,
            # Lineage of a failed *replay*: resolved through sub-selects so a
            # referenced row that retention already removed yields NULL instead
            # of a foreign-key error that would lose the whole registration.
            "replay_of_message_id": _existing(DlqMessage.id, record.replay_of_message_id),
            "replay_id": _existing(DlqReplay.id, record.replay_id),
            "trace_parent": record.trace_parent,
            "original_ingested_at": record.ingested_at,
            "quarantined_at": func.now(),
            "last_failure_at": func.now(),
            "registered_at": func.now(),
            "updated_at": func.now(),
        }
        updates: dict[str, object] = {
            key: value for key, value in values.items() if key != "quarantined_at"
        }
        # A redelivery is a new failure observation for the same original
        # record; the first quarantine time and the row identity never change.
        updates["failure_count"] = DlqMessage.failure_count + 1
        updates["last_failure_at"] = func.now()
        updates["attempts"] = case(
            (DlqMessage.attempts < observed_attempts, observed_attempts),
            else_=DlqMessage.attempts,
        )
        updates["status"] = case(
            (
                DlqMessage.status.in_(
                    (DlqMessageStatus.REGISTERED, DlqMessageStatus.REPLAY_FAILED)
                ),
                DlqMessageStatus.REGISTERED,
            ),
            else_=DlqMessage.status,
        )
        # The trusted reference time only ever moves earlier (a redelivery is
        # validated later than the first delivery), never later.
        if record.ingested_at is None:
            del updates["original_ingested_at"]
        else:
            updates["original_ingested_at"] = func.least(
                DlqMessage.original_ingested_at,
                literal(record.ingested_at, DateTime(timezone=True)),
            )
        if copy.stored:
            # A fresh inline copy invalidates an earlier retention purge.
            updates["payload_purged_at"] = None
        session: AsyncSession
        try:
            async with self._session_factory() as session:
                statement = (
                    insert(DlqMessage)
                    .values(**values)
                    .on_conflict_do_update(
                        constraint="uq_dlq_messages_origin",
                        set_=updates,
                    )
                    .returning(DlqMessage.id)
                )
                message_id = await session.scalar(statement)
                await commit_session(session)
        except (SQLAlchemyError, FleetPulseError) as exc:
            raise DeadLetterPublishError(
                "dead-letter registry is unavailable; the message was not acknowledged"
            ) from exc
        DLQ_MESSAGES_REGISTERED.labels(consumer, category.value).inc()
        logger.debug(
            "Registered DLQ message %s from %s[%d]@%d (category=%s)",
            message_id,
            record.topic,
            record.partition,
            record.offset,
            category.value,
        )
        return message_id

    async def record_published(
        self,
        message_id: UUID | None,
        receipt: DeadLetterReceipt | None,
    ) -> None:
        if message_id is None or receipt is None:
            return
        try:
            async with self._session_factory() as session:
                await session.execute(
                    update(DlqMessage)
                    .where(DlqMessage.id == message_id)
                    .values(
                        dlq_topic=receipt.topic,
                        dlq_partition=receipt.partition,
                        dlq_offset=receipt.offset,
                        dlq_timestamp_ms=receipt.timestamp_ms,
                        registered_at=func.now(),
                        updated_at=func.now(),
                    )
                )
                await commit_session(session)
        except SQLAlchemyError as exc:
            # The broker has the envelope but the registry cannot point at it.
            # The Kafka publisher treats this as a *degraded* registry write
            # (``fleetpulse_dlq_registry_degraded_total{stage="coordinates"}``)
            # and still commits the offset: the envelope is durable and carries
            # ``dlq_message_id``, and an inline payload copy keeps the row
            # replayable. Only a payload larger than the inline cap is then
            # unreplayable through the API (no coordinates to read it from).
            raise DeadLetterPublishError(
                "dead-letter registry could not store the DLQ coordinates"
            ) from exc

    async def record_failure(self, message_id: UUID | None) -> None:
        if message_id is None:
            return
        try:
            async with self._session_factory() as session:
                await session.execute(
                    update(DlqMessage)
                    .where(DlqMessage.id == message_id)
                    .values(updated_at=func.now())
                )
                await commit_session(session)
        except SQLAlchemyError:  # pragma: no cover - best effort diagnostics
            logger.warning("Could not update DLQ registry after a failed publication")
        logger.debug("DLQ publication failed for registry message %s", message_id)


def correlation_id_for_audit() -> str | None:  # pragma: no cover - trivial indirection
    """Expose the ambient correlation id for worker audit details."""
    return get_correlation_id()
