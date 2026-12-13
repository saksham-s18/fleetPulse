"""Durable replay job model.

A job describes one replay of PostgreSQL telemetry into Redis. All progress is
persisted: the keyset cursor and counters are written after every batch, so a
crashed or stopped worker's job can be resumed by any other worker. A worker
owns a job only while it holds an unexpired lease; every write is fenced by
``locked_by`` so a worker that lost its lease can never overwrite its
successor's progress.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import ReplayJobKind, ReplayJobStatus


class ReplayJob(Base):
    """One incremental replay or full projection rebuild."""

    __tablename__ = "replay_jobs"
    __table_args__ = (
        CheckConstraint("batch_size >= 1 AND batch_size <= 5000", name="batch_size_range"),
        CheckConstraint("max_events IS NULL OR max_events >= 1", name="max_events_positive"),
        CheckConstraint(
            "(cursor_recorded_at IS NULL) = (cursor_event_id IS NULL)",
            name="cursor_complete",
        ),
        CheckConstraint(
            "window_start IS NULL OR window_end IS NULL OR window_start <= window_end",
            name="window_order",
        ),
        CheckConstraint(
            "vehicle_id IS NULL OR shipment_id IS NULL",
            name="single_entity_scope",
        ),
        CheckConstraint(
            "events_scanned >= 0 AND events_applied >= 0 AND events_unchanged >= 0 "
            "AND events_stale >= 0 AND events_rejected >= 0 AND batches_done >= 0",
            name="counters_non_negative",
        ),
        CheckConstraint(
            "status <> 'running' OR (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name="running_has_lease",
        ),
        Index("ix_replay_jobs_status_created_at", "status", "created_at"),
        # At most one queued/running job per kind and scope. A rebuild always
        # uses scope 'full', so two rebuilds can never be active together.
        Index(
            "uq_replay_jobs_active_scope",
            "kind",
            "scope_key",
            unique=True,
            postgresql_where=text("status IN ('queued', 'running')"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    kind: Mapped[ReplayJobKind] = mapped_column(enum_column(ReplayJobKind, "replay_job_kind"))
    status: Mapped[ReplayJobStatus] = mapped_column(
        enum_column(ReplayJobStatus, "replay_job_status"),
        nullable=False,
        default=ReplayJobStatus.QUEUED,
        server_default=ReplayJobStatus.QUEUED.value,
    )
    scope_key: Mapped[str] = mapped_column(String(255), nullable=False)

    vehicle_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    shipment_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    window_start: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    window_end: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    batch_size: Mapped[int] = mapped_column(Integer, nullable=False, default=100)
    max_events: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    # Persisted keyset cursor: the next batch starts strictly after this pair.
    cursor_recorded_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    cursor_event_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)

    batches_done: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    events_scanned: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    events_applied: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    events_unchanged: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    events_stale: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    events_rejected: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)

    # Rebuild-only state: phase machine, shadow namespace and replay watermark.
    phase: Mapped[str | None] = mapped_column(String(24), nullable=True)
    target_namespace: Mapped[str | None] = mapped_column(String(64), nullable=True)
    previous_namespace: Mapped[str | None] = mapped_column(String(64), nullable=True)
    watermark_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    cancel_requested: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    not_before: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    # Lease-based ownership; see module docstring.
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    #: W3C ``traceparent`` of the API request that created the job, so the
    #: worker's execution spans join the request's trace.
    trace_parent: Mapped[str | None] = mapped_column(String(55), nullable=True)

    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(500), nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
