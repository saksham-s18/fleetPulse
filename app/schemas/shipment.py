"""Shipment request and response schemas."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationInfo, field_validator, model_validator

from app.models.enums import ShipmentStatus
from app.schemas.common import Location, RequestModel

_DELIVERY_FIELDS = ("expected_delivery_at", "earliest_delivery_at", "latest_delivery_at")


def _require_timezone(value: datetime | None, info: ValidationInfo) -> datetime | None:
    """Reject naive datetimes so timestamps are unambiguous."""
    if value is not None and value.tzinfo is None:
        raise ValueError(f"{info.field_name} must include a timezone offset")
    return value


def validate_delivery_window(
    earliest: datetime | None, expected: datetime | None, latest: datetime | None
) -> None:
    """``earliest <= expected <= latest`` for whichever of them are set."""
    if earliest is not None and latest is not None and earliest > latest:
        raise ValueError("earliest_delivery_at must not be after latest_delivery_at")
    if expected is not None:
        if earliest is not None and expected < earliest:
            raise ValueError("expected_delivery_at must not be before earliest_delivery_at")
        if latest is not None and expected > latest:
            raise ValueError("expected_delivery_at must not be after latest_delivery_at")


class ShipmentCreate(RequestModel):
    """Payload for creating a shipment."""

    reference: str = Field(min_length=1, max_length=64)
    origin: Location
    destination: Location
    expected_delivery_at: datetime | None = None
    #: Delivery window. The deadline used for delay detection is
    #: ``latest_delivery_at``, or ``expected_delivery_at`` without it.
    earliest_delivery_at: datetime | None = None
    latest_delivery_at: datetime | None = None

    _validate_timezones = field_validator(*_DELIVERY_FIELDS)(_require_timezone)

    @model_validator(mode="after")
    def _window_order(self) -> "ShipmentCreate":
        validate_delivery_window(
            self.earliest_delivery_at, self.expected_delivery_at, self.latest_delivery_at
        )
        return self


class ShipmentUpdate(RequestModel):
    """Payload for partially updating a shipment."""

    reference: str | None = Field(default=None, min_length=1, max_length=64)
    origin: Location | None = None
    destination: Location | None = None
    expected_delivery_at: datetime | None = None
    earliest_delivery_at: datetime | None = None
    latest_delivery_at: datetime | None = None

    # The window order is checked against the stored values by the service.
    _validate_timezones = field_validator(*_DELIVERY_FIELDS)(_require_timezone)


class ShipmentStatusUpdate(RequestModel):
    """Payload for changing only a shipment's status."""

    status: ShipmentStatus


class LocationRead(BaseModel):
    """Location representation.

    Fields are optional so legacy rows with partial JSONB locations can still be
    returned without breaking the API. New requests are validated by the strict
    :class:`~app.schemas.common.Location` schema.
    """

    name: str | None = None
    latitude: float | None = None
    longitude: float | None = None


class ShipmentRead(BaseModel):
    """Public shipment representation."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    reference: str
    origin: LocationRead
    destination: LocationRead
    status: ShipmentStatus
    expected_delivery_at: datetime | None
    earliest_delivery_at: datetime | None = None
    latest_delivery_at: datetime | None = None
    #: Set when the shipment was marked delivered.
    delivered_at: datetime | None = None
    created_at: datetime
    updated_at: datetime
