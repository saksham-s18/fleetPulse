"""Durable operational alerts and their lifecycle history.

An alert is created by the evaluators (geofence transitions, route deviation)
or by the inactivity monitor and then moves ``open -> acknowledged ->
resolved``. Idempotency is enforced by the database:

- ``dedupe_key`` is unique, so reprocessing the same triggering event (Kafka
  redelivery, worker restart) can never create a second alert;
- partial unique indexes allow at most one *unresolved* ``VEHICLE_INACTIVE``
  alert per vehicle and one unresolved ``ROUTE_DEVIATION`` alert per vehicle and
  shipment, so a continuing condition does not raise a new alert on every cycle.
  Once the alert is resolved the condition may raise a fresh one (re-trigger).

``alert_transitions`` keeps the full status history with timestamps and actors.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import AlertSeverity, AlertStatus, AlertType
from app.models.tenant import TenantScoped


class Alert(TenantScoped, Base):
    """One alert about one vehicle (optionally tied to a shipment and a geofence)."""

    __tablename__ = "alerts"
    __table_args__ = (
        CheckConstraint(
            "(status = 'open' AND acknowledged_at IS NULL AND resolved_at IS NULL) OR "
            "(status = 'acknowledged' AND acknowledged_at IS NOT NULL AND resolved_at IS NULL) OR "
            "(status = 'resolved' AND resolved_at IS NOT NULL)",
            name="status_timestamps",
        ),
        ForeignKeyConstraint(
            ["organization_id", "vehicle_id"],
            ["vehicles.organization_id", "vehicles.id"],
            name="fk_alerts_org_vehicle",
            ondelete="RESTRICT",
        ),
        Index("ix_alerts_org_created_at", "organization_id", "created_at"),
        Index("ix_alerts_status_created_at", "status", "created_at"),
        Index("ix_alerts_vehicle_id_created_at", "vehicle_id", "created_at"),
        Index("ix_alerts_type_status", "type", "status"),
        Index("ix_alerts_shipment_id", "shipment_id"),
        Index("ix_alerts_geofence_id", "geofence_id"),
        # Retention walks resolved alerts in (resolved_at, id) keyset order.
        Index(
            "ix_alerts_resolved_retention",
            "resolved_at",
            "id",
            postgresql_where=text("status = 'resolved'"),
        ),
        # One unresolved inactivity alert per vehicle.
        Index(
            "uq_alerts_unresolved_inactive_vehicle",
            "vehicle_id",
            unique=True,
            postgresql_where=text("type = 'VEHICLE_INACTIVE' AND status <> 'resolved'"),
        ),
        # One unresolved route-deviation alert per vehicle and shipment.
        Index(
            "uq_alerts_unresolved_deviation",
            "vehicle_id",
            "shipment_id",
            unique=True,
            postgresql_where=text("type = 'ROUTE_DEVIATION' AND status <> 'resolved'"),
        ),
        # One unresolved delay alert per shipment (severity follows the delay).
        Index(
            "uq_alerts_unresolved_shipment_delay",
            "shipment_id",
            unique=True,
            postgresql_where=text("type = 'SHIPMENT_DELAY' AND status <> 'resolved'"),
        ),
        # One unresolved prolonged-stop alert per vehicle.
        Index(
            "uq_alerts_unresolved_prolonged_stop",
            "vehicle_id",
            unique=True,
            postgresql_where=text("type = 'PROLONGED_STOP' AND status <> 'resolved'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    type: Mapped[AlertType] = mapped_column(
        enum_column(AlertType, "alert_type", length=24), nullable=False
    )
    severity: Mapped[AlertSeverity] = mapped_column(
        enum_column(AlertSeverity, "alert_severity"), nullable=False
    )
    status: Mapped[AlertStatus] = mapped_column(
        enum_column(AlertStatus, "alert_status", length=16),
        nullable=False,
        default=AlertStatus.OPEN,
        server_default=AlertStatus.OPEN.value,
    )

    vehicle_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicles.id", ondelete="RESTRICT"), nullable=False
    )
    shipment_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("shipments.id", ondelete="SET NULL"), nullable=True
    )
    geofence_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("geofences.id", ondelete="SET NULL"), nullable=True
    )
    #: The GPS event that triggered the alert (no foreign key: it may not be persisted yet).
    event_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)

    dedupe_key: Mapped[str] = mapped_column(String(200), nullable=False, unique=True)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    message: Mapped[str] = mapped_column(String(500), nullable=False)
    #: Small, non-sensitive context (distances, thresholds, names, coordinates).
    details: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )

    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
    acknowledged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    #: Legacy free-text label, kept for historical rows and API compatibility.
    acknowledged_by: Mapped[str | None] = mapped_column(String(100), nullable=True)
    acknowledged_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resolved_by: Mapped[str | None] = mapped_column(String(100), nullable=True)
    resolved_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    resolution_note: Mapped[str | None] = mapped_column(String(500), nullable=True)


class AlertTransition(Base):
    """One entry of an alert's status history."""

    __tablename__ = "alert_transitions"
    __table_args__ = (Index("ix_alert_transitions_alert_id_created_at", "alert_id", "created_at"),)

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    alert_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("alerts.id", ondelete="CASCADE"), nullable=False
    )
    from_status: Mapped[AlertStatus | None] = mapped_column(
        enum_column(AlertStatus, "alert_transition_from", length=16), nullable=True
    )
    to_status: Mapped[AlertStatus] = mapped_column(
        enum_column(AlertStatus, "alert_transition_to", length=16), nullable=False
    )
    #: Safe display label. New authenticated transitions also set actor_user_id.
    actor: Mapped[str] = mapped_column(String(100), nullable=False)
    actor_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    note: Mapped[str | None] = mapped_column(String(500), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
