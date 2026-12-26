"""Fleet management: devices, standing driver pairings and maintenance.

- ``Device`` is the physical unit. It keeps its identity while it is moved
  between vehicles. Authentication is unchanged: credentials stay bound to a
  *vehicle*, and additionally remember the device they were issued to, so
  removing a device from a vehicle can revoke exactly its credentials.
- ``DriverVehicleAssignment`` is who usually drives a vehicle. It is
  independent of ``VehicleAssignment``, which is one delivery.
- ``MaintenanceRecord`` is planned or performed work on a vehicle.

Rows are closed, never deleted, so the history stays complete.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKeyConstraint,
    Index,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import DeviceStatus, MaintenanceKind, MaintenanceStatus
from app.models.tenant import TenantScoped


def _own_vehicle(table: str) -> ForeignKeyConstraint:
    """The referenced vehicle belongs to the same organization."""
    return ForeignKeyConstraint(
        ["organization_id", "vehicle_id"],
        ["vehicles.organization_id", "vehicles.id"],
        name=f"fk_{table}_org_vehicle",
        ondelete="RESTRICT",
    )


class Device(TenantScoped, Base):
    __tablename__ = "devices"
    __table_args__ = (
        _own_vehicle("devices"),
        UniqueConstraint("organization_id", "serial_number", name="uq_devices_serial_number"),
        UniqueConstraint("organization_id", "id", name="uq_devices_org_id"),
        #: One device per vehicle (unbound devices have no vehicle).
        UniqueConstraint("vehicle_id", name="uq_devices_vehicle_id"),
        CheckConstraint("(vehicle_id IS NULL) = (bound_at IS NULL)", name="binding_time"),
        CheckConstraint("status <> 'retired' OR vehicle_id IS NULL", name="retired_is_unbound"),
        Index("ix_devices_org_created_at", "organization_id", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    serial_number: Mapped[str] = mapped_column(String(100), nullable=False)
    label: Mapped[str | None] = mapped_column(String(100), nullable=True)
    model: Mapped[str | None] = mapped_column(String(100), nullable=True)
    firmware_version: Mapped[str | None] = mapped_column(String(50), nullable=True)
    status: Mapped[DeviceStatus] = mapped_column(
        enum_column(DeviceStatus, "device_status"),
        nullable=False,
        default=DeviceStatus.ACTIVE,
        server_default=DeviceStatus.ACTIVE.value,
    )
    vehicle_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    bound_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class DriverVehicleAssignment(TenantScoped, Base):
    __tablename__ = "driver_vehicle_assignments"
    __table_args__ = (
        _own_vehicle("driver_vehicle_assignments"),
        ForeignKeyConstraint(
            ["organization_id", "driver_id"],
            ["drivers.organization_id", "drivers.id"],
            name="fk_driver_vehicle_assignments_org_driver",
            ondelete="RESTRICT",
        ),
        CheckConstraint("ended_at IS NULL OR ended_at >= assigned_at", name="time_range"),
        Index(
            "uq_driver_vehicle_assignments_active_vehicle",
            "vehicle_id",
            unique=True,
            postgresql_where=text("ended_at IS NULL"),
        ),
        Index(
            "uq_driver_vehicle_assignments_active_driver",
            "driver_id",
            unique=True,
            postgresql_where=text("ended_at IS NULL"),
        ),
        Index("ix_driver_vehicle_assignments_vehicle", "vehicle_id", "assigned_at"),
        Index("ix_driver_vehicle_assignments_driver", "driver_id", "assigned_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    vehicle_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    driver_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    assigned_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    #: released, replaced, vehicle_deactivated or driver_deactivated.
    end_reason: Mapped[str | None] = mapped_column(String(32), nullable=True)


class MaintenanceRecord(TenantScoped, Base):
    __tablename__ = "maintenance_records"
    __table_args__ = (
        _own_vehicle("maintenance_records"),
        CheckConstraint(
            "(status = 'scheduled' AND started_at IS NULL AND finished_at IS NULL)"
            " OR (status = 'in_progress' AND started_at IS NOT NULL AND finished_at IS NULL)"
            " OR (status = 'completed' AND started_at IS NOT NULL AND finished_at IS NOT NULL)"
            " OR (status = 'cancelled' AND finished_at IS NOT NULL)",
            name="status_times",
        ),
        Index(
            "uq_maintenance_records_in_progress_vehicle",
            "vehicle_id",
            unique=True,
            postgresql_where=text("status = 'in_progress'"),
        ),
        Index("ix_maintenance_records_vehicle", "vehicle_id", "created_at"),
        # The fleet's list: planned work by date.
        Index(
            "ix_maintenance_records_org_status_scheduled",
            "organization_id",
            "status",
            "scheduled_for",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    vehicle_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    kind: Mapped[MaintenanceKind] = mapped_column(
        enum_column(MaintenanceKind, "maintenance_kind"), nullable=False
    )
    status: Mapped[MaintenanceStatus] = mapped_column(
        enum_column(MaintenanceStatus, "maintenance_status"),
        nullable=False,
        default=MaintenanceStatus.SCHEDULED,
        server_default=MaintenanceStatus.SCHEDULED.value,
    )
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    notes: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    scheduled_for: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
