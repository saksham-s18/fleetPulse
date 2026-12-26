"""Route plan request and response schemas."""

from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models.enums import ShipmentStatus
from app.schemas.common import RequestModel

MAX_STOPS = 100
MAX_GEOMETRY_POINTS = 10_000

Latitude = Annotated[float, Field(ge=-90, le=90, allow_inf_nan=False)]
Longitude = Annotated[float, Field(ge=-180, le=180, allow_inf_nan=False)]


class RouteStop(RequestModel):
    """One stop of a route: origin, waypoint or destination, in visiting order."""

    name: str | None = Field(default=None, min_length=1, max_length=120)
    latitude: Latitude
    longitude: Longitude


class RoutePlan(RequestModel):
    """The plan of one revision: ordered stops and an optional path.

    Without ``geometry`` the path is the straight (great-circle) line through
    the stops. With it, the geometry must start and end within 1 km of the
    first and last stop and pass every waypoint in order; it is used as given
    (e.g. exported from a road router). Distances and the planned duration are
    computed by the server (duration at ``INTELLIGENCE_PLANNING_SPEED_KMPH``).
    """

    stops: list[RouteStop] = Field(min_length=2, max_length=MAX_STOPS)
    geometry: list[tuple[Latitude, Longitude]] | None = Field(
        default=None, min_length=2, max_length=MAX_GEOMETRY_POINTS
    )


class RouteRevise(RoutePlan):
    """The next plan of a route."""

    based_on_revision: int | None = Field(
        default=None,
        ge=1,
        description="The revision this plan started from. If the route has a newer one, the "
        "request is refused with 409 `stale_update` instead of replacing it unseen.",
    )


class RouteCreate(RoutePlan):
    name: str = Field(min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=500)

    @field_validator("name")
    @classmethod
    def _strip_name(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("name must not be blank")
        return stripped


class RouteUpdate(RequestModel):
    """Metadata only: a route's plan is changed by adding a revision."""

    name: str | None = Field(default=None, min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=500)
    is_active: bool | None = None


class RouteRevisionRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    route_id: UUID
    revision: int
    stops: list[dict[str, object]]
    #: Present only when the path differs from the stops.
    geometry: list[list[float]] | None
    distance_m: float
    duration_s: int
    provider: str
    created_at: datetime


class RouteRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    description: str | None
    is_active: bool
    current_revision: int
    created_at: datetime
    updated_at: datetime
    #: Figures of the current revision, also in lists.
    distance_m: float
    duration_s: int
    stop_count: int
    #: The current revision's plan.
    current: RouteRevisionRead | None = None


class ShipmentRouteAssign(RequestModel):
    route_id: UUID
    #: A specific revision; defaults to the route's current revision.
    revision: int | None = Field(default=None, ge=1)


class RouteShipment(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    reference: str
    status: ShipmentStatus


class RouteVehicle(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    registration_number: str


class RouteUse(BaseModel):
    """One period in which a shipment followed the route."""

    id: UUID
    shipment: RouteShipment
    vehicle: RouteVehicle | None = Field(description="The vehicle carrying the shipment now.")
    revision: int
    assigned_at: datetime
    ended_at: datetime | None


class ShipmentRouteRead(BaseModel):
    """One (current or historical) route assignment of a shipment."""

    id: UUID
    shipment_id: UUID
    route_id: UUID
    route_name: str
    revision: int
    route_revision_id: UUID
    distance_m: float
    duration_s: int
    assigned_at: datetime
    ended_at: datetime | None
