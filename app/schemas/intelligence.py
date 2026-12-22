"""Shipment and vehicle intelligence response schemas (read-only)."""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from app.models.enums import (
    DelayStatus,
    EtaBasis,
    EtaConfidence,
    MovementState,
    StopStatus,
    TripStatus,
)


class Coordinates(BaseModel):
    latitude: float
    longitude: float


class EtaRead(BaseModel):
    eta: datetime | None
    confidence: EtaConfidence
    basis: EtaBasis
    computed_at: datetime | None
    #: Speed, remaining distance, GPS age and the factors behind the estimate.
    explanation: dict[str, Any]


class DelayRead(BaseModel):
    status: DelayStatus
    deadline: datetime | None
    #: Positive: late against the deadline (estimated, or actual once delivered).
    delay_seconds: float | None
    evaluated_at: datetime | None
    explanation: dict[str, Any]


class RouteProgressRead(BaseModel):
    route_kind: str | None
    route_revision_id: UUID | None
    along_m: float | None
    remaining_m: float | None
    progress: float | None
    off_route_m: float | None


class ShipmentIntelligenceRead(BaseModel):
    shipment_id: UUID
    vehicle_id: UUID | None
    earliest_delivery_at: datetime | None
    expected_delivery_at: datetime | None
    latest_delivery_at: datetime | None
    delivered_at: datetime | None
    last_position: Coordinates | None
    last_recorded_at: datetime | None
    route: RouteProgressRead
    eta: EtaRead
    delay: DelayRead
    updated_at: datetime | None


class IntelligenceEventRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    event_type: str
    schema_version: str
    vehicle_id: UUID | None
    shipment_id: UUID | None
    occurred_at: datetime
    correlation_id: str | None
    payload: dict[str, Any]
    created_at: datetime


class TripRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    vehicle_id: UUID
    shipment_id: UUID | None
    status: TripStatus
    started_at: datetime
    start_latitude: float
    start_longitude: float
    ended_at: datetime | None
    end_latitude: float | None
    end_longitude: float | None
    end_reason: str | None
    #: Final distance once completed; for an active trip the live distance.
    distance_m: float


class StopRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    vehicle_id: UUID
    trip_id: UUID | None
    shipment_id: UUID | None
    status: StopStatus
    started_at: datetime
    ended_at: datetime | None
    latitude: float
    longitude: float
    prolonged: bool
    prolonged_at: datetime | None
    #: The start was inferred across a telemetry gap at the same place.
    gap_inferred: bool


class TripDetailRead(TripRead):
    stops: list[StopRead]


class VehicleIntelligenceRead(BaseModel):
    vehicle_id: UUID
    state: MovementState
    state_since: datetime | None
    last_recorded_at: datetime | None
    last_position: Coordinates | None
    speed_kmph: float | None
    current_trip: TripRead | None
    current_stop: StopRead | None
    #: The in-transit shipment the vehicle currently carries, if any.
    shipment_id: UUID | None
