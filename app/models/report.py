"""Scheduled analytics reports: what to produce, for whom, and each execution.

A :class:`ReportRun` is the durable job state. The notification worker claims
it with a lease; ``attempts`` is the fencing token, as for e-mail deliveries.
The finished file is stored with the run (gzip), so a report keeps saying what
it said when it was made, and it is deleted with the run after
``REPORT_RETENTION_DAYS``.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    LargeBinary,
    SmallInteger,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import ReportFrequency, ReportKind, ReportRunStatus
from app.models.tenant import TenantScoped


def _id() -> Mapped[uuid.UUID]:
    return mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)


def _own_schedule(table: str) -> ForeignKeyConstraint:
    """The referenced schedule belongs to the same organization."""
    return ForeignKeyConstraint(
        ["organization_id", "schedule_id"],
        ["report_schedules.organization_id", "report_schedules.id"],
        name=f"fk_{table}_org_schedule",
        ondelete="CASCADE",
    )


class ReportSchedule(TenantScoped, Base):
    __tablename__ = "report_schedules"
    __table_args__ = (
        UniqueConstraint("organization_id", "id", name="uq_report_schedules_org_id"),
        CheckConstraint("hour BETWEEN 0 AND 23", name="hour_of_day"),
        CheckConstraint("enabled = (next_run_at IS NOT NULL)", name="enabled_has_next_run"),
        Index("ix_report_schedules_due", "next_run_at", postgresql_where=text("enabled")),
    )

    id: Mapped[uuid.UUID] = _id()
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    report: Mapped[ReportKind] = mapped_column(
        enum_column(ReportKind, "report_kind", length=32), nullable=False
    )
    frequency: Mapped[ReportFrequency] = mapped_column(
        enum_column(ReportFrequency, "report_frequency"), nullable=False
    )
    #: Local hour, in the organization's time zone, at which it is produced.
    hour: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    #: Also announce it by e-mail to recipients whose preferences allow it.
    email: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    next_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class ReportRecipient(TenantScoped, Base):
    """A member who is told when a report is ready, if still allowed to read it."""

    __tablename__ = "report_recipients"
    __table_args__ = (
        _own_schedule("report_recipients"),
        UniqueConstraint("schedule_id", "user_id", name="uq_report_recipients_member"),
        Index("ix_report_recipients_user_id", "user_id"),
    )

    id: Mapped[uuid.UUID] = _id()
    schedule_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )


class ReportRun(TenantScoped, Base):
    __tablename__ = "report_runs"
    __table_args__ = (
        _own_schedule("report_runs"),
        # One report per period, however many workers notice that it is due.
        UniqueConstraint("schedule_id", "first_day", "last_day", name="uq_report_runs_period"),
        CheckConstraint("first_day <= last_day", name="period_order"),
        CheckConstraint(
            "(status = 'running') = (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name="running_has_lease",
        ),
        CheckConstraint(
            "(status = 'succeeded') = (content IS NOT NULL AND row_count IS NOT NULL)",
            name="succeeded_has_content",
        ),
        CheckConstraint(
            "(status IN ('succeeded', 'failed')) = (finished_at IS NOT NULL)",
            name="finished_time",
        ),
        Index(
            "ix_report_runs_due",
            "next_attempt_at",
            postgresql_where=text("status IN ('pending', 'running')"),
        ),
        Index("ix_report_runs_org_created_at", "organization_id", "created_at"),
        Index("ix_report_runs_finished_at", "finished_at"),
    )

    id: Mapped[uuid.UUID] = _id()
    schedule_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    #: Copied from the schedule, which may change afterwards.
    report: Mapped[ReportKind] = mapped_column(
        enum_column(ReportKind, "report_run_kind", length=32), nullable=False
    )
    first_day: Mapped[date] = mapped_column(Date, nullable=False)
    last_day: Mapped[date] = mapped_column(Date, nullable=False)
    timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[ReportRunStatus] = mapped_column(
        enum_column(ReportRunStatus, "report_run_status"),
        nullable=False,
        default=ReportRunStatus.PENDING,
        server_default=ReportRunStatus.PENDING.value,
    )
    attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    #: A short code (``too_many_rows``, ``database_timeout``), never driver text.
    last_error: Mapped[str | None] = mapped_column(String(64), nullable=True)
    row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    #: The CSV file, gzip-compressed. Never loaded by accident.
    content: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True, deferred=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
