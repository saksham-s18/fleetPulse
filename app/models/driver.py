"""Driver domain model."""

from __future__ import annotations

import uuid
from datetime import date, datetime
from typing import TYPE_CHECKING

from sqlalchemy import Date, DateTime, Enum, Index, String, UniqueConstraint, func
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import DriverAvailability, DriverStatus, enum_values
from app.models.tenant import TenantScoped

if TYPE_CHECKING:
    from app.models.vehicle_assignment import VehicleAssignment


class Driver(TenantScoped, Base):
    """A driver who can be assigned to vehicles and shipments."""

    __tablename__ = "drivers"
    __table_args__ = (
        UniqueConstraint("organization_id", "license_number", name="uq_drivers_license_number"),
        UniqueConstraint("organization_id", "phone", name="uq_drivers_phone"),
        UniqueConstraint("organization_id", "id", name="uq_drivers_org_id"),
        Index("ix_drivers_org_created_at", "organization_id", "created_at"),
        Index("ix_drivers_org_license_expires_on", "organization_id", "license_expires_on"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    full_name: Mapped[str] = mapped_column(String(200), nullable=False)
    phone: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
    )
    license_number: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
    )
    status: Mapped[DriverStatus] = mapped_column(
        Enum(
            DriverStatus,
            values_callable=enum_values,
            native_enum=False,
            create_constraint=True,
            validate_strings=True,
            length=32,
            name="driver_status",
        ),
        nullable=False,
        default=DriverStatus.ACTIVE,
        server_default=DriverStatus.ACTIVE.value,
    )
    email: Mapped[str | None] = mapped_column(String(320), nullable=True)
    license_class: Mapped[str | None] = mapped_column(String(32), nullable=True)
    #: ISO 3166-1 alpha-2.
    license_issuing_country: Mapped[str | None] = mapped_column(String(2), nullable=True)
    #: Last day on which the licence is valid.
    license_expires_on: Mapped[date | None] = mapped_column(Date, nullable=True)
    availability: Mapped[DriverAvailability] = mapped_column(
        enum_column(DriverAvailability, "driver_availability"),
        nullable=False,
        default=DriverAvailability.AVAILABLE,
        server_default=DriverAvailability.AVAILABLE.value,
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
        back_populates="driver",
        primaryjoin="Driver.id == VehicleAssignment.driver_id",
        foreign_keys="VehicleAssignment.driver_id",
        passive_deletes=True,
    )
