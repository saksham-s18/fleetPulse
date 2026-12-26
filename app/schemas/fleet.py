"""Contracts of driver pairings, maintenance, overviews and activity histories."""

from datetime import datetime
from enum import StrEnum
from typing import Any, Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from app.models.enums import (
    DriverAvailability,
    DriverStatus,
    MaintenanceKind,
    MaintenanceStatus,
    VehicleStatus,
)
from app.models.vehicle_assignment import VehicleAssignment
from app.schemas.common import EXPECTED, RequestModel
from app.schemas.device import DeviceRead
from app.schemas.driver import DriverRead
from app.schemas.vehicle import VehicleRead


class _FromAttributes(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class PairedVehicle(_FromAttributes):
    id: UUID
    registration_number: str
    vehicle_type: str
    status: VehicleStatus


class PairedDriver(_FromAttributes):
    id: UUID
    full_name: str
    status: DriverStatus
    availability: DriverAvailability


class PairingCreate(RequestModel):
    driver_id: UUID


class PairingRead(_FromAttributes):
    """One period in which a driver was the vehicle's usual driver."""

    id: UUID
    vehicle: PairedVehicle
    driver: PairedDriver
    assigned_at: datetime
    ended_at: datetime | None
    end_reason: str | None = Field(
        description="released, replaced, vehicle_deactivated or driver_deactivated."
    )


class MaintenanceCreate(RequestModel):
    kind: MaintenanceKind
    title: str = Field(min_length=1, max_length=200)
    notes: str | None = Field(default=None, max_length=1000)
    scheduled_for: AwareDatetime | None = None


class MaintenanceFinish(RequestModel):
    notes: str | None = Field(
        default=None, max_length=1000, description="Replaces the record's notes when given."
    )


class MaintenanceRead(_FromAttributes):
    id: UUID
    vehicle_id: UUID
    kind: MaintenanceKind
    status: MaintenanceStatus
    title: str
    notes: str | None
    scheduled_for: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    created_at: datetime
    updated_at: datetime


class MaintenanceDue(StrEnum):
    """How pressing planned work is."""

    OVERDUE = "overdue"
    DUE_SOON = "due_soon"
    LATER = "later"
    UNDATED = "undated"


class MaintenanceSort(StrEnum):
    #: What is due first comes first, work without a date last.
    SCHEDULED = "scheduled"
    #: The service history: the last finished first.
    FINISHED = "finished"


class FleetMaintenanceRead(MaintenanceRead):
    """A maintenance record as the whole fleet's list shows it."""

    vehicle: PairedVehicle
    due: MaintenanceDue | None = Field(
        description="For scheduled work only. `due_soon` begins as many days before the date as "
        "the reminder does."
    )


class MaintenanceUpdate(RequestModel):
    """Change a record that is not finished. The date moves only before work starts."""

    kind: MaintenanceKind | None = None
    title: str | None = Field(default=None, min_length=1, max_length=200)
    notes: str | None = Field(default=None, max_length=1000)
    scheduled_for: AwareDatetime | None = Field(
        default=None, description="`null` takes the date away."
    )
    expected_updated_at: AwareDatetime | None = Field(default=None, description=EXPECTED)

    @model_validator(mode="after")
    def _validate_update(self) -> Self:
        if not self.model_fields_set - {"expected_updated_at"}:
            raise ValueError("send at least one field to change")
        for field in ("kind", "title"):
            if field in self.model_fields_set and getattr(self, field) is None:
                raise ValueError(f"'{field}' must not be null")
        return self


class MaintenanceSummary(BaseModel):
    """Open work of the whole fleet."""

    overdue: int
    due_soon: int
    later: int
    undated: int
    in_progress: int
    due_within_days: int = Field(description="What `due_soon` means.")


class MaintenanceOverview(BaseModel):
    current: MaintenanceRead | None
    next_scheduled: MaintenanceRead | None


class LastPosition(BaseModel):
    """The newest stored position and how old it is."""

    latitude: float
    longitude: float
    speed_kmh: float
    recorded_at: datetime
    received_at: datetime
    age_seconds: float
    is_stale: bool = Field(
        description="Older than the organization's `gps_stale_after_seconds` setting."
    )


class ActiveDelivery(BaseModel):
    assignment_id: UUID
    shipment_id: UUID
    vehicle_id: UUID
    driver_id: UUID
    assigned_at: datetime

    @classmethod
    def of(cls, assignment: VehicleAssignment) -> Self:
        return cls(
            assignment_id=assignment.id,
            shipment_id=assignment.shipment_id,
            vehicle_id=assignment.vehicle_id,
            driver_id=assignment.driver_id,
            assigned_at=assignment.assigned_at,
        )


class VehicleOverview(BaseModel):
    vehicle: VehicleRead
    driver: PairedDriver | None
    device: DeviceRead | None
    last_position: LastPosition | None
    maintenance: MaintenanceOverview
    active_delivery: ActiveDelivery | None


class DriverOverview(BaseModel):
    driver: DriverRead
    vehicle: PairedVehicle | None
    active_delivery: ActiveDelivery | None


class ActivityRead(_FromAttributes):
    """One entry of a vehicle's, driver's or device's history."""

    id: UUID
    occurred_at: datetime
    action: str
    resource_type: str
    resource_id: str | None
    outcome: str
    actor_user_id: UUID | None
    actor_label: str | None
    details: dict[str, Any]
