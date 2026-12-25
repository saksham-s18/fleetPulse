"""Shipment domain model."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Enum,
    Index,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.infrastructure.database import Base
from app.models.enums import ShipmentStatus, enum_values
from app.models.tenant import TenantScoped

if TYPE_CHECKING:
    from app.models.vehicle_assignment import VehicleAssignment


class Shipment(TenantScoped, Base):
    """A delivery request that can be assigned to a vehicle and driver."""

    __tablename__ = "shipments"
    __table_args__ = (
        CheckConstraint(
            "earliest_delivery_at IS NULL OR latest_delivery_at IS NULL "
            "OR earliest_delivery_at <= latest_delivery_at",
            name="delivery_window_order",
        ),
        UniqueConstraint("organization_id", "reference", name="uq_shipments_reference"),
        UniqueConstraint("organization_id", "id", name="uq_shipments_org_id"),
        Index("ix_shipments_org_created_at", "organization_id", "created_at"),
        # Analytics: what was delivered, and what was due, in a period.
        Index(
            "ix_shipments_org_delivered_at",
            "organization_id",
            "delivered_at",
            postgresql_where=text("delivered_at IS NOT NULL"),
        ),
        Index(
            "ix_shipments_org_deadline",
            "organization_id",
            text("COALESCE(latest_delivery_at, expected_delivery_at)"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    reference: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )
    origin: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    destination: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    status: Mapped[ShipmentStatus] = mapped_column(
        Enum(
            ShipmentStatus,
            values_callable=enum_values,
            native_enum=False,
            create_constraint=True,
            validate_strings=True,
            length=32,
            name="shipment_status",
        ),
        nullable=False,
        default=ShipmentStatus.CREATED,
        server_default=ShipmentStatus.CREATED.value,
    )
    expected_delivery_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    #: Delivery window. ``latest_delivery_at`` (or, without it,
    #: ``expected_delivery_at``) is the deadline delay intelligence measures.
    earliest_delivery_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    latest_delivery_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    #: Set when the shipment moves to ``delivered``.
    delivered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    assignments: Mapped[list[VehicleAssignment]] = relationship(
        back_populates="shipment",
        primaryjoin="Shipment.id == VehicleAssignment.shipment_id",
        foreign_keys="VehicleAssignment.shipment_id",
        passive_deletes=True,
    )
