"""Quarantined telemetry and the audit trail of event-time remediation runs.

Rows written before event-time validation existed may carry a device
``recorded_at`` far beyond the server ``received_at``. Remediation moves each
such row, unmodified, from ``gps_telemetry`` into ``gps_telemetry_quarantine``
in the same transaction as the delete, so the original observation is never
lost and never counted twice. The quarantine table deliberately has no foreign
keys: it must keep the original values even if referenced rows change later.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    func,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base

REMEDIATION_RUN_STATUSES = ("running", "succeeded", "failed", "interrupted")


class TelemetryRemediationRun(Base):
    """One executed remediation (dry runs are read-only and never stored)."""

    __tablename__ = "telemetry_remediation_runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('running', 'succeeded', 'failed', 'interrupted')",
            name="status_valid",
        ),
        CheckConstraint("max_future_skew_seconds >= 0", name="skew_non_negative"),
        Index("ix_telemetry_remediation_runs_started_at", "started_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="running")
    phase: Mapped[str] = mapped_column(String(32), nullable=False, default="quarantine")
    operator: Mapped[str] = mapped_column(String(200), nullable=False)
    reason: Mapped[str | None] = mapped_column(String(300), nullable=True)
    max_future_skew_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    batch_size: Mapped[int] = mapped_column(Integer, nullable=False)
    repair_redis: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    telemetry_quarantined: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    geofence_states_repaired: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    redis_entries_replaced: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    redis_entries_removed: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    redis_entries_skipped: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    last_error: Mapped[str | None] = mapped_column(String(500), nullable=True)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class GpsTelemetryQuarantine(Base):
    """An original ``gps_telemetry`` row removed by remediation, kept verbatim."""

    __tablename__ = "gps_telemetry_quarantine"
    __table_args__ = (
        Index("ix_gps_telemetry_quarantine_vehicle_recorded_at", "vehicle_id", "recorded_at"),
        Index("ix_gps_telemetry_quarantine_run_id", "run_id"),
        Index("ix_gps_telemetry_quarantine_quarantined_at", "quarantined_at"),
    )

    # --- the original row, column for column -------------------------------
    event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True)
    vehicle_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    shipment_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    latitude: Mapped[float] = mapped_column(Float, nullable=False)
    longitude: Mapped[float] = mapped_column(Float, nullable=False)
    speed_kmh: Mapped[float] = mapped_column(Float, nullable=False)
    heading: Mapped[float | None] = mapped_column(Float, nullable=True)
    recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(32), nullable=False)
    # --- quarantine metadata -----------------------------------------------
    reason: Mapped[str] = mapped_column(String(64), nullable=False)
    detail: Mapped[str] = mapped_column(String(500), nullable=False)
    max_future_skew_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    run_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("telemetry_remediation_runs.id", ondelete="SET NULL"),
        nullable=True,
    )
    quarantined_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
