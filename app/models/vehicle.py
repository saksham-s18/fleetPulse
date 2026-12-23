"""Vehicle domain model."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    Enum,
    Float,
    Index,
    String,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import FuelType, VehicleStatus, enum_values
from app.models.tenant import TenantScoped

if TYPE_CHECKING:
    from app.models.vehicle_assignment import VehicleAssignment


class Vehicle(TenantScoped, Base):
    """A fleet vehicle that can be assigned to shipments."""

    __tablename__ = "vehicles"
    __table_args__ = (
        # Unique per organization: a global constraint would tell one tenant
        # which registrations another one has.
        UniqueConstraint(
            "organization_id", "registration_number", name="uq_vehicles_registration_number"
        ),
        UniqueConstraint("organization_id", "device_id", name="uq_vehicles_device_id"),
        # Target of the composite foreign keys that keep references inside one tenant.
        UniqueConstraint("organization_id", "id", name="uq_vehicles_org_id"),
        Index("ix_vehicles_org_created_at", "organization_id", "created_at"),
        CheckConstraint("capacity_kg >= 0", name="capacity_kg_non_negative"),
        CheckConstraint("capacity_volume_m3 >= 0", name="capacity_volume_non_negative"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    registration_number: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
    )
    vehicle_type: Mapped[str] = mapped_column(String(50), nullable=False)
    status: Mapped[VehicleStatus] = mapped_column(
        Enum(
            VehicleStatus,
            values_callable=enum_values,
            native_enum=False,
            create_constraint=True,
            validate_strings=True,
            length=32,
            name="vehicle_status",
        ),
        nullable=False,
        default=VehicleStatus.ACTIVE,
        server_default=VehicleStatus.ACTIVE.value,
    )
    device_id: Mapped[str | None] = mapped_column(
        String(100),
        nullable=True,
    )
    #: Maximum payload.
    capacity_kg: Mapped[float | None] = mapped_column(Float, nullable=True)
    capacity_volume_m3: Mapped[float | None] = mapped_column(Float, nullable=True)
    fuel_type: Mapped[FuelType | None] = mapped_column(
        enum_column(FuelType, "fuel_type"), nullable=True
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
        back_populates="vehicle",
        primaryjoin="Vehicle.id == VehicleAssignment.vehicle_id",
        foreign_keys="VehicleAssignment.vehicle_id",
        passive_deletes=True,
    )
