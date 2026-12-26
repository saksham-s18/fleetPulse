"""Geofence definitions and the per-vehicle state used to detect transitions.

A geofence is either a circle (center + radius) or a simple polygon, applies to
one vehicle or to the whole fleet, and can require a *dwell time*: a vehicle
must stay on the other side of the boundary for that long before an enter or
exit is confirmed (this suppresses GPS jitter at the boundary).

``GeofenceVehicleState`` is the durable memory of the evaluator. One row per
(geofence, vehicle) stores the confirmed zone state, an optional pending
candidate state, and the ``(recorded_at, event_id)`` of the last event applied;
the evaluator only ever moves that pair forward, which makes duplicates and
out-of-order deliveries harmless.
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
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import GeofenceShape, ZoneState
from app.models.tenant import TenantScoped


class Geofence(TenantScoped, Base):
    """A circular or polygonal area for one organization's fleet, or one of its vehicles."""

    __tablename__ = "geofences"
    __table_args__ = (
        CheckConstraint(
            "(shape = 'circle' AND center_latitude IS NOT NULL AND center_longitude IS NOT NULL "
            "AND radius_meters IS NOT NULL AND vertices IS NULL) OR "
            "(shape = 'polygon' AND vertices IS NOT NULL AND center_latitude IS NULL "
            "AND center_longitude IS NULL AND radius_meters IS NULL)",
            name="shape_fields",
        ),
        CheckConstraint("radius_meters IS NULL OR radius_meters > 0", name="radius_positive"),
        CheckConstraint(
            "center_latitude IS NULL OR (center_latitude >= -90 AND center_latitude <= 90)",
            name="center_latitude_range",
        ),
        CheckConstraint(
            "center_longitude IS NULL OR (center_longitude >= -180 AND center_longitude <= 180)",
            name="center_longitude_range",
        ),
        CheckConstraint("dwell_seconds >= 0 AND dwell_seconds <= 86400", name="dwell_range"),
        CheckConstraint(
            "min_latitude <= max_latitude AND min_longitude <= max_longitude "
            "AND min_latitude >= -90 AND max_latitude <= 90 "
            "AND min_longitude >= -180 AND max_longitude <= 180",
            name="bounding_box_valid",
        ),
        ForeignKeyConstraint(
            ["organization_id", "vehicle_id"],
            ["vehicles.organization_id", "vehicles.id"],
            name="fk_geofences_org_vehicle",
            ondelete="CASCADE",
        ),
        Index("ix_geofences_org_created_at", "organization_id", "created_at"),
        Index("ix_geofences_vehicle_id", "vehicle_id"),
        # The evaluator loads "active and (fleet-wide or this vehicle)".
        Index("ix_geofences_active_vehicle", "is_active", "vehicle_id"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    description: Mapped[str | None] = mapped_column(String(500), nullable=True)
    shape: Mapped[GeofenceShape] = mapped_column(
        enum_column(GeofenceShape, "geofence_shape"), nullable=False
    )

    center_latitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    center_longitude: Mapped[float | None] = mapped_column(Float, nullable=True)
    radius_meters: Mapped[float | None] = mapped_column(Float, nullable=True)
    #: Polygon ring as ``[[latitude, longitude], ...]`` without a repeated first point.
    vertices: Mapped[list[list[float]] | None] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )

    # Bounding box (degrees) of the shape: a cheap pre-filter before real geometry.
    min_latitude: Mapped[float] = mapped_column(Float, nullable=False)
    max_latitude: Mapped[float] = mapped_column(Float, nullable=False)
    min_longitude: Mapped[float] = mapped_column(Float, nullable=False)
    max_longitude: Mapped[float] = mapped_column(Float, nullable=False)

    #: ``NULL`` applies the geofence to every vehicle of the organization.
    vehicle_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("vehicles.id", ondelete="CASCADE"), nullable=True
    )
    dwell_seconds: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    #: Whether a confirmed entry or exit is also announced to people. The alert
    #: and the event are recorded either way.
    notify_on_enter: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    notify_on_exit: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
    deactivated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class GeofenceVehicleState(Base):
    """Confirmed and pending zone state of one vehicle for one geofence."""

    __tablename__ = "geofence_vehicle_states"
    __table_args__ = (
        CheckConstraint(
            "(pending_state IS NULL) = (pending_since IS NULL)", name="pending_complete"
        ),
        CheckConstraint(
            "pending_state IS NULL OR pending_state <> zone_state", name="pending_differs"
        ),
        Index("ix_geofence_vehicle_states_vehicle_id", "vehicle_id"),
    )

    geofence_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("geofences.id", ondelete="CASCADE"),
        primary_key=True,
    )
    vehicle_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("vehicles.id", ondelete="CASCADE"),
        primary_key=True,
    )
    zone_state: Mapped[ZoneState] = mapped_column(
        enum_column(ZoneState, "geofence_zone_state", length=8), nullable=False
    )
    pending_state: Mapped[ZoneState | None] = mapped_column(
        enum_column(ZoneState, "geofence_pending_state", length=8), nullable=True
    )
    pending_since: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    # Ordering guard: only an event strictly after this pair is ever applied.
    last_event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    last_recorded_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    state_changed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
