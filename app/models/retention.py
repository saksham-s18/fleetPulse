"""Durable retention runs, per-policy progress and the telemetry archive.

A retention run removes (or archives) history that is older than a configured
period, one bounded batch per transaction. Everything a crashed worker needs to
continue is persisted *in the same transaction as each batch*:

- the frozen ``cutoff`` per policy (computed once, when the policy starts, from
  the database clock), so a resumed run never moves its boundary;
- a keyset cursor ``(cursor_at, cursor_id)`` per policy, so protected rows are
  not rescanned forever;
- the counters, so totals stay exact across restarts.

Exactly one run can be queued or running at a time (partial unique index on the
constant ``lock_key``). Ownership is a lease plus the monotonic ``attempts``
fencing token, the same scheme as replay jobs: a worker that lost its lease can
never commit a batch for the run it no longer owns.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import (
    RetentionPolicyName,
    RetentionPolicyStatus,
    RetentionRunStatus,
    RetentionTrigger,
)
from app.schemas.gps import GPS_SCHEMA_VERSION

RETENTION_LOCK_KEY = "retention"


class RetentionRun(Base):
    """One retention execution (dry run or real) over a set of policies."""

    __tablename__ = "retention_runs"
    __table_args__ = (
        CheckConstraint(
            "status <> 'running' OR (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name="running_has_lease",
        ),
        CheckConstraint("attempts >= 0", name="attempts_non_negative"),
        CheckConstraint("max_attempts >= 1", name="max_attempts_positive"),
        Index("ix_retention_runs_status_created", "status", "created_at"),
        Index("ix_retention_runs_created_at_id", "created_at", "id"),
        # The single-run guarantee: at most one queued or running run.
        Index(
            "uq_retention_runs_active",
            "lock_key",
            unique=True,
            postgresql_where=text("status IN ('queued', 'running')"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    lock_key: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=RETENTION_LOCK_KEY,
        server_default=RETENTION_LOCK_KEY,
    )
    status: Mapped[RetentionRunStatus] = mapped_column(
        enum_column(RetentionRunStatus, "retention_run_status"),
        nullable=False,
        default=RetentionRunStatus.QUEUED,
        server_default=RetentionRunStatus.QUEUED.value,
    )
    trigger: Mapped[RetentionTrigger] = mapped_column(
        enum_column(RetentionTrigger, "retention_trigger"), nullable=False
    )
    dry_run: Mapped[bool] = mapped_column(Boolean, nullable=False)
    reason: Mapped[str | None] = mapped_column(String(300), nullable=True)

    requested_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    requested_by_label: Mapped[str | None] = mapped_column(String(128), nullable=True)
    correlation_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    trace_parent: Mapped[str | None] = mapped_column(String(55), nullable=True)

    cancel_requested: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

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

    policies: Mapped[list[RetentionRunPolicy]] = relationship(
        lazy="selectin",
        order_by="RetentionRunPolicy.position",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )


class RetentionRunPolicy(Base):
    """Progress, frozen boundary and counters of one policy inside one run."""

    __tablename__ = "retention_run_policies"
    __table_args__ = (
        CheckConstraint(
            "(cursor_at IS NULL) = (cursor_id IS NULL)",
            name="cursor_complete",
        ),
        CheckConstraint(
            "scanned >= 0 AND eligible >= 0 AND deleted >= 0 AND archived >= 0 "
            "AND protected >= 0 AND cascaded >= 0 AND batches >= 0",
            name="counters_non_negative",
        ),
        CheckConstraint("retention_days >= 1", name="retention_days_positive"),
        CheckConstraint("action IN ('delete', 'archive')", name="action_valid"),
    )

    run_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("retention_runs.id", ondelete="CASCADE"),
        primary_key=True,
    )
    policy: Mapped[RetentionPolicyName] = mapped_column(
        enum_column(RetentionPolicyName, "retention_policy_name", length=32),
        primary_key=True,
    )
    position: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[RetentionPolicyStatus] = mapped_column(
        enum_column(RetentionPolicyStatus, "retention_policy_status"),
        nullable=False,
        default=RetentionPolicyStatus.PENDING,
        server_default=RetentionPolicyStatus.PENDING.value,
    )
    retention_days: Mapped[int] = mapped_column(Integer, nullable=False)
    action: Mapped[str] = mapped_column(String(16), nullable=False, default="delete")
    #: Frozen when the policy starts; never moves on resume.
    cutoff: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    cursor_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    cursor_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)

    scanned: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    eligible: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    deleted: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    archived: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    protected: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    cascaded: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    batches: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    duration_seconds: Mapped[float] = mapped_column(Float, nullable=False, default=0.0)

    detail: Mapped[str | None] = mapped_column(String(300), nullable=True)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(String(500), nullable=True)

    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class GpsTelemetryArchive(Base):
    """Cold copy of telemetry moved out by retention (``action=archive``).

    Same columns as ``gps_telemetry`` plus ``archived_at``, keyed by
    ``event_id`` so archiving is idempotent. There are intentionally no
    foreign keys: archived history must not block deleting a vehicle later,
    and the table is meant to be dumped and truncated by operators.
    """

    __tablename__ = "gps_telemetry_archive"
    __table_args__ = (Index("ix_gps_telemetry_archive_recorded_at", "recorded_at"),)

    event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    vehicle_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    shipment_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    latitude: Mapped[float] = mapped_column(Float, nullable=False)
    longitude: Mapped[float] = mapped_column(Float, nullable=False)
    speed_kmh: Mapped[float] = mapped_column(Float, nullable=False)
    heading: Mapped[float | None] = mapped_column(Float, nullable=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    schema_version: Mapped[str] = mapped_column(
        String(32), nullable=False, default=GPS_SCHEMA_VERSION
    )
    archived_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
