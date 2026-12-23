"""Planned routes, their immutable revisions and shipment route assignments.

``Route`` is the identity an operator manages (name, description, active
flag). The plan itself - ordered stops, optional geometry, planned distance and
duration - lives in ``RouteRevision`` rows, which are never modified: changing
a route's geometry creates revision ``n + 1``.

``ShipmentRouteAssignment`` points a shipment at one *revision*, and keeps its
history (``ended_at``). A shipment therefore always keeps the plan it was
evaluated against, even after the route is revised or deactivated, and
historical ETA and deviation evidence stays explainable.

Derived data is stored only where it is a snapshot of a decision: the
planned distance and duration are what the provider computed at the time (a
later provider or planning speed must not rewrite history). The geometry is
stored only when it differs from the stops (supplied by a client or a road
provider); for straight-line plans the stops *are* the geometry.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base
from app.models.tenant import TenantScoped


class Route(TenantScoped, Base):
    __tablename__ = "routes"
    __table_args__ = (
        CheckConstraint("current_revision >= 1", name="current_revision_positive"),
        Index("ix_routes_org_created_at", "organization_id", "created_at"),
        Index("ix_routes_is_active_created_at", "is_active", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    description: Mapped[str | None] = mapped_column(String(500), nullable=True)
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    current_revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    created_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class RouteRevision(Base):
    __tablename__ = "route_revisions"
    __table_args__ = (
        UniqueConstraint("route_id", "revision", name="uq_route_revisions_route_id_revision"),
        CheckConstraint("revision >= 1", name="revision_positive"),
        CheckConstraint("distance_m > 0", name="distance_positive"),
        CheckConstraint("duration_s > 0", name="duration_positive"),
        CheckConstraint("jsonb_typeof(stops) = 'array'", name="stops_is_array"),
        CheckConstraint(
            "geometry IS NULL OR jsonb_typeof(geometry) = 'array'", name="geometry_is_array"
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    route_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("routes.id", ondelete="RESTRICT"), nullable=False
    )
    revision: Mapped[int] = mapped_column(Integer, nullable=False)
    #: Ordered ``[{"name": str | null, "latitude": float, "longitude": float}]``:
    #: origin, waypoints, destination.
    stops: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    #: ``[[latitude, longitude], ...]`` when the path differs from the stops.
    # none_as_null: Python None must be SQL NULL, not JSON null, which the
    # geometry_is_array CHECK (rightly) rejects.
    geometry: Mapped[list[list[float]] | None] = mapped_column(
        JSONB(none_as_null=True), nullable=True
    )
    distance_m: Mapped[float] = mapped_column(Float, nullable=False)
    duration_s: Mapped[int] = mapped_column(Integer, nullable=False)
    provider: Mapped[str] = mapped_column(String(32), nullable=False)
    created_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    def path(self) -> list[list[float]]:
        """The polyline to follow: the stored geometry, or the stops."""
        if self.geometry:
            return [list(point) for point in self.geometry]
        return [[stop["latitude"], stop["longitude"]] for stop in self.stops]


class ShipmentRouteAssignment(Base):
    __tablename__ = "shipment_route_assignments"
    __table_args__ = (
        CheckConstraint(
            "ended_at IS NULL OR ended_at >= assigned_at", name="assignment_time_range"
        ),
        Index("ix_shipment_route_assignments_shipment_id", "shipment_id", "assigned_at"),
        Index("ix_shipment_route_assignments_route_revision_id", "route_revision_id"),
        Index(
            "uq_shipment_route_assignments_active_shipment",
            "shipment_id",
            unique=True,
            postgresql_where=text("ended_at IS NULL"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    shipment_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("shipments.id", ondelete="RESTRICT"), nullable=False
    )
    route_revision_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("route_revisions.id", ondelete="RESTRICT"), nullable=False
    )
    assigned_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True
    )
    assigned_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
