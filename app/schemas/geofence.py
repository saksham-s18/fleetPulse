"""Geofence request and response schemas."""

from datetime import datetime
from typing import Self
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, model_validator

from app.models.enums import GeofenceShape, ZoneState
from app.models.geofence import Geofence, GeofenceVehicleState
from app.schemas.common import EXPECTED, RequestModel
from app.services.geometry import GeometryError, Point, validate_polygon

MAX_POLYGON_VERTICES = 200
MAX_RADIUS_METERS = 500_000.0
MAX_DWELL_SECONDS = 86_400


class Vertex(RequestModel):
    """One polygon corner."""

    latitude: float = Field(ge=-90, le=90, allow_inf_nan=False)
    longitude: float = Field(ge=-180, le=180, allow_inf_nan=False)


def check_geometry(
    *,
    shape: GeofenceShape,
    center_latitude: float | None,
    center_longitude: float | None,
    radius_meters: float | None,
    vertices: list[Vertex] | None,
) -> None:
    """Validate that exactly the fields of ``shape`` are present and form valid geometry."""
    if shape is GeofenceShape.CIRCLE:
        if center_latitude is None or center_longitude is None or radius_meters is None:
            raise ValueError(
                "a circle requires center_latitude, center_longitude and radius_meters"
            )
        if vertices is not None:
            raise ValueError("a circle must not have vertices")
        return
    if vertices is None:
        raise ValueError("a polygon requires vertices")
    if center_latitude is not None or center_longitude is not None or radius_meters is not None:
        raise ValueError("a polygon must not have a center or radius")
    try:
        validate_polygon(
            [(vertex.latitude, vertex.longitude) for vertex in vertices],
            max_vertices=MAX_POLYGON_VERTICES,
        )
    except GeometryError as exc:
        raise ValueError(str(exc)) from exc


class _GeometryFields(RequestModel):
    """Geometry fields shared by create and update payloads."""

    center_latitude: float | None = Field(default=None, ge=-90, le=90, allow_inf_nan=False)
    center_longitude: float | None = Field(default=None, ge=-180, le=180, allow_inf_nan=False)
    radius_meters: float | None = Field(
        default=None, gt=0, le=MAX_RADIUS_METERS, allow_inf_nan=False
    )
    vertices: list[Vertex] | None = Field(default=None, max_length=MAX_POLYGON_VERTICES + 1)


class GeofenceCreate(_GeometryFields):
    """Create a circle (``center_*`` + ``radius_meters``) or a polygon (``vertices``).

    ``vehicle_id`` binds the geofence to one vehicle; omit it for a fleet-wide
    geofence. ``dwell_seconds`` is how long a vehicle must stay on the other side
    of the boundary before an enter or exit is confirmed (0 = immediately).
    """

    name: str = Field(min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=500)
    shape: GeofenceShape
    vehicle_id: UUID | None = None
    dwell_seconds: int = Field(default=0, ge=0, le=MAX_DWELL_SECONDS)
    notify_on_enter: bool = Field(
        default=False, description="Notify members when a vehicle enters, besides the alert."
    )
    notify_on_exit: bool = Field(
        default=False, description="Notify members when a vehicle leaves, besides the alert."
    )

    @model_validator(mode="after")
    def _validate_geometry(self) -> Self:
        check_geometry(
            shape=self.shape,
            center_latitude=self.center_latitude,
            center_longitude=self.center_longitude,
            radius_meters=self.radius_meters,
            vertices=self.vertices,
        )
        return self


class GeofenceUpdate(_GeometryFields):
    """Partially update a geofence.

    Geometry is replaced as a whole: send ``shape`` together with the complete
    geometry of that shape. Sending ``"vehicle_id": null`` makes the geofence
    fleet-wide. Changing the geometry or the vehicle resets the stored
    per-vehicle state, because it no longer describes the new area.
    """

    name: str | None = Field(default=None, min_length=1, max_length=120)
    description: str | None = Field(default=None, max_length=500)
    shape: GeofenceShape | None = None
    vehicle_id: UUID | None = None
    dwell_seconds: int | None = Field(default=None, ge=0, le=MAX_DWELL_SECONDS)
    notify_on_enter: bool | None = None
    notify_on_exit: bool | None = None
    expected_updated_at: AwareDatetime | None = Field(default=None, description=EXPECTED)

    @property
    def has_geometry(self) -> bool:
        return self.shape is not None

    @model_validator(mode="after")
    def _validate_update(self) -> Self:
        geometry_fields = {"center_latitude", "center_longitude", "radius_meters", "vertices"}
        sent_geometry = bool(geometry_fields & self.model_fields_set)
        if self.shape is None:
            if sent_geometry:
                raise ValueError("send 'shape' together with the geometry fields")
        else:
            check_geometry(
                shape=self.shape,
                center_latitude=self.center_latitude,
                center_longitude=self.center_longitude,
                radius_meters=self.radius_meters,
                vertices=self.vertices,
            )
        for field in ("name", "dwell_seconds", "notify_on_enter", "notify_on_exit"):
            if field in self.model_fields_set and getattr(self, field) is None:
                raise ValueError(f"'{field}' must not be null")
        return self


class VertexRead(BaseModel):
    latitude: float
    longitude: float


class GeofenceRead(BaseModel):
    id: UUID
    name: str
    description: str | None
    shape: GeofenceShape
    center_latitude: float | None
    center_longitude: float | None
    radius_meters: float | None
    vertices: list[VertexRead] | None
    vehicle_id: UUID | None
    dwell_seconds: int
    notify_on_enter: bool
    notify_on_exit: bool
    is_active: bool
    created_at: datetime
    updated_at: datetime
    deactivated_at: datetime | None

    @classmethod
    def from_geofence(cls, geofence: Geofence) -> Self:
        return cls(
            id=geofence.id,
            name=geofence.name,
            description=geofence.description,
            shape=geofence.shape,
            center_latitude=geofence.center_latitude,
            center_longitude=geofence.center_longitude,
            radius_meters=geofence.radius_meters,
            vertices=(
                None
                if geofence.vertices is None
                else [VertexRead(latitude=lat, longitude=lon) for lat, lon in geofence.vertices]
            ),
            vehicle_id=geofence.vehicle_id,
            dwell_seconds=geofence.dwell_seconds,
            notify_on_enter=geofence.notify_on_enter,
            notify_on_exit=geofence.notify_on_exit,
            is_active=geofence.is_active,
            created_at=geofence.created_at,
            updated_at=geofence.updated_at,
            deactivated_at=geofence.deactivated_at,
        )


class GeofenceStateRead(BaseModel):
    """Where one vehicle currently is relative to one geofence."""

    geofence_id: UUID
    vehicle_id: UUID
    zone_state: ZoneState
    pending_state: ZoneState | None
    pending_since: datetime | None
    last_recorded_at: datetime
    state_changed_at: datetime | None

    @classmethod
    def from_state(cls, state: GeofenceVehicleState) -> Self:
        return cls(
            geofence_id=state.geofence_id,
            vehicle_id=state.vehicle_id,
            zone_state=state.zone_state,
            pending_state=state.pending_state,
            pending_since=state.pending_since,
            last_recorded_at=state.last_recorded_at,
            state_changed_at=state.state_changed_at,
        )


def polygon_points(vertices: list[Vertex]) -> list[Point]:
    """Normalised open ring of ``vertices`` as ``(latitude, longitude)`` tuples."""
    return validate_polygon(
        [(vertex.latitude, vertex.longitude) for vertex in vertices],
        max_vertices=MAX_POLYGON_VERTICES,
    )
