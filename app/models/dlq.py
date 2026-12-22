"""Durable dead-letter registry and controlled replay records.

The Kafka dead-letter topics remain the transport-level quarantine (they keep
the original envelope and per-vehicle key). This registry stores only the
metadata needed to inspect and replay a quarantine safely:

- identity and coordinates of the original record and of the DLQ record;
- a bounded inline copy of the original payload (large payloads stay only in
  Kafka and are referenced by their DLQ coordinates);
- the failure category and a truncated error summary;
- every replay request, its actor, lease and durable outcome.

Rows are never required for Kafka offsets to advance: the registry is written
before the DLQ publication is acknowledged and the consumer only commits its
offset after both succeed. The two stores therefore form a recoverable pair,
not a exactly-once transaction.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import (
    DlqFailureCategory,
    DlqMessageStatus,
    DlqReplayStatus,
)


class DlqMessage(Base):
    """One quarantined message, independent of how often it was dead-lettered."""

    __tablename__ = "dlq_messages"
    __table_args__ = (
        # The same original record is only registered once. A retry after an
        # ambiguous DLQ acknowledgement updates the row instead of duplicating
        # the operational view.
        UniqueConstraint(
            "consumer_group",
            "original_topic",
            "original_partition",
            "original_offset",
            name="uq_dlq_messages_origin",
        ),
        CheckConstraint(
            "original_partition >= 0 AND original_offset >= 0",
            name="origin_coordinates_non_negative",
        ),
        CheckConstraint(
            "payload_size >= 0 AND error_type IS NOT NULL",
            name="payload_and_error_valid",
        ),
        CheckConstraint(
            "payload_stored = false OR payload IS NOT NULL",
            name="stored_payload_present",
        ),
        CheckConstraint("replay_count >= 0", name="replay_count_non_negative"),
        CheckConstraint("attempts >= 1", name="attempts_positive"),
        CheckConstraint("failure_count >= 1", name="failure_count_positive"),
        Index("ix_dlq_messages_consumer_status", "consumer", "status", "quarantined_at"),
        Index("ix_dlq_messages_category_quarantined", "failure_category", "quarantined_at"),
        Index("ix_dlq_messages_event_id", "event_id"),
        Index("ix_dlq_messages_vehicle_id", "vehicle_id"),
        Index("ix_dlq_messages_quarantined_at", "quarantined_at"),
        Index("ix_dlq_messages_dlq_coordinates", "dlq_topic", "dlq_partition", "dlq_offset"),
        Index("ix_dlq_messages_payload_retention", "payload_purged_at", "quarantined_at"),
        Index("ix_dlq_messages_consumer_last_failure", "consumer", "last_failure_at"),
        # Re-quarantine lookup for a replay ("did the replayed event fail again?").
        Index(
            "ix_dlq_messages_replay_id",
            "replay_id",
            postgresql_where=text("replay_id IS NOT NULL"),
        ),
        Index(
            "ix_dlq_messages_replay_of_message_id",
            "replay_of_message_id",
            postgresql_where=text("replay_of_message_id IS NOT NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    consumer: Mapped[str] = mapped_column(String(32), nullable=False)
    consumer_group: Mapped[str] = mapped_column(String(249), nullable=False)

    original_topic: Mapped[str] = mapped_column(String(249), nullable=False)
    original_partition: Mapped[int] = mapped_column(Integer, nullable=False)
    original_offset: Mapped[int] = mapped_column(BigInteger, nullable=False)
    original_timestamp_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    original_key: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)

    # Filled after the broker acknowledges the DLQ publication. Nullable while
    # a publication is in flight or after an ambiguous failure.
    dlq_topic: Mapped[str | None] = mapped_column(String(249), nullable=True)
    dlq_partition: Mapped[int | None] = mapped_column(Integer, nullable=True)
    dlq_offset: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    dlq_timestamp_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    event_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    vehicle_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)

    payload: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)
    payload_size: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    payload_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    payload_stored: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    payload_purged_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    failure_category: Mapped[DlqFailureCategory] = mapped_column(
        enum_column(DlqFailureCategory, "dlq_failure_category", length=24),
        nullable=False,
    )
    error_type: Mapped[str] = mapped_column(String(64), nullable=False)
    error_message: Mapped[str] = mapped_column(String(500), nullable=False)
    #: Processing attempts that ended in this quarantine (handler retries + 1).
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    #: How often the same original record was observed failing. Redelivery
    #: after an unacknowledged DLQ publication can increment this again.
    failure_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )

    status: Mapped[DlqMessageStatus] = mapped_column(
        enum_column(DlqMessageStatus, "dlq_message_status", length=20),
        nullable=False,
        default=DlqMessageStatus.REGISTERED,
        server_default=DlqMessageStatus.REGISTERED.value,
    )
    replay_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    last_replayed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    discarded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    discarded_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )
    discard_reason: Mapped[str | None] = mapped_column(String(300), nullable=True)

    #: Lineage: set when the failed record was itself a controlled replay of an
    #: earlier quarantine (the replay publisher stamps the Kafka headers). A
    #: repeated failure therefore becomes a *new* row linked to its source, so
    #: the history of both failures is preserved. ``SET NULL`` keeps the newer
    #: row when retention removes the older one.
    replay_of_message_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("dlq_messages.id", ondelete="SET NULL"),
        nullable=True,
    )
    replay_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("dlq_replays.id", ondelete="SET NULL", use_alter=True),
        nullable=True,
    )
    #: W3C ``traceparent`` of the consumer span that quarantined the record.
    trace_parent: Mapped[str | None] = mapped_column(String(55), nullable=True)
    #: Trusted receive time the original record was validated against (the API
    #: ingestion header or the consumer clock, whichever was earlier). A DLQ
    #: replay re-validates event time against it; ``NULL`` for rows registered
    #: before this column existed, which fall back to ``quarantined_at``.
    original_ingested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    quarantined_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    last_failure_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )
    registered_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class DlqReplay(Base):
    """One controlled attempt to re-publish a registered message.

    The row is claimed by a worker under ``FOR UPDATE SKIP LOCKED`` and a
    time-limited lease. ``attempts`` is a monotonic fencing token: progress
    writes only apply while ``locked_by`` and ``attempts`` still match the
    claim, so a zombie worker can never overwrite its successor.
    """

    __tablename__ = "dlq_replays"
    __table_args__ = (
        CheckConstraint("attempts >= 0", name="attempts_non_negative"),
        CheckConstraint("max_attempts >= 1", name="max_attempts_positive"),
        CheckConstraint(
            "status <> 'publishing' OR (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name="publishing_has_lease",
        ),
        Index("ix_dlq_replays_status_created", "status", "created_at"),
        Index("ix_dlq_replays_message_created", "message_id", "created_at"),
        Index("ix_dlq_replays_requested_by", "requested_by_user_id", "created_at"),
        # One in-flight attempt per message. Published/completed/failed rows
        # remain as history and do not block a later explicit replay.
        Index(
            "uq_dlq_replays_active_message",
            "message_id",
            unique=True,
            postgresql_where=text("status IN ('requested', 'publishing', 'processing')"),
        ),
        UniqueConstraint(
            "message_id",
            "idempotency_key",
            name="uq_dlq_replays_idempotency",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    message_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("dlq_messages.id", ondelete="CASCADE"),
        nullable=False,
    )
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[DlqReplayStatus] = mapped_column(
        enum_column(DlqReplayStatus, "dlq_replay_status", length=16),
        nullable=False,
        default=DlqReplayStatus.REQUESTED,
        server_default=DlqReplayStatus.REQUESTED.value,
    )

    target_topic: Mapped[str] = mapped_column(String(249), nullable=False)
    partition_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    payload_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    #: Correlation id of the API request that requested the replay. The worker
    #: re-binds it so API, worker, audit and re-published Kafka header agree.
    correlation_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    #: W3C ``traceparent`` of the API request; the worker continues that trace.
    trace_parent: Mapped[str | None] = mapped_column(String(55), nullable=True)

    reason: Mapped[str | None] = mapped_column(String(500), nullable=True)
    requested_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )
    requested_by_label: Mapped[str | None] = mapped_column(String(128), nullable=True)

    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    not_before: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    cancel_requested: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )

    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(500), nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    # Explicit: dlq_messages.replay_id also links the two tables (lineage).
    message: Mapped[DlqMessage] = relationship(lazy="selectin", foreign_keys=[message_id])
