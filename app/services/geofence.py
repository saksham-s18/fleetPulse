"""Geofence management: validated CRUD, activation and state inspection.

Evaluation of GPS events against geofences lives in
:mod:`app.services.geofence_evaluation`; this module only maintains the
definitions the evaluator reads.
"""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import NotFoundError, StaleUpdateError
from app.models.enums import GeofenceShape, ZoneState
from app.models.geofence import Geofence
from app.models.vehicle import Vehicle
from app.repositories.geofence import GeofenceRepository
from app.schemas.common import Page
from app.schemas.geofence import (
    GeofenceCreate,
    GeofenceRead,
    GeofenceStateRead,
    GeofenceUpdate,
    Vertex,
    polygon_points,
)
from app.services.audit import AuditAction, AuditService
from app.services.geometry import (
    Point,
    circle_bounding_box,
    polygon_bounding_box,
)
from app.services.pagination import build_page
from app.services.transactions import commit_session


def _apply_geometry(
    geofence: Geofence,
    *,
    shape: GeofenceShape,
    center_latitude: float | None,
    center_longitude: float | None,
    radius_meters: float | None,
    vertices: list[Vertex] | None,
) -> None:
    """Set the shape-specific columns and the bounding box (schemas validated the input)."""
    geofence.shape = shape
    if shape is GeofenceShape.CIRCLE:
        assert center_latitude is not None and center_longitude is not None
        assert radius_meters is not None
        geofence.center_latitude = center_latitude
        geofence.center_longitude = center_longitude
        geofence.radius_meters = radius_meters
        geofence.vertices = None
        box = circle_bounding_box((center_latitude, center_longitude), radius_meters)
    else:
        assert vertices is not None
        ring: list[Point] = polygon_points(vertices)
        geofence.center_latitude = None
        geofence.center_longitude = None
        geofence.radius_meters = None
        geofence.vertices = [[lat, lon] for lat, lon in ring]
        box = polygon_bounding_box(ring)
    geofence.min_latitude, geofence.max_latitude, geofence.min_longitude, geofence.max_longitude = (
        box
    )


class GeofenceService:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._geofences = GeofenceRepository(session)
        self._audit = AuditService(session)

    async def _require_vehicle(self, vehicle_id: UUID) -> None:
        if await self._session.get(Vehicle, vehicle_id) is None:
            raise NotFoundError("Vehicle not found.")

    async def _require(self, geofence_id: UUID, *, for_update: bool = False) -> Geofence:
        geofence = await self._geofences.get(geofence_id, for_update=for_update)
        if geofence is None:
            raise NotFoundError("Geofence not found.")
        return geofence

    async def create(
        self, data: GeofenceCreate, *, geofence_id: UUID | None = None
    ) -> GeofenceRead:
        if data.vehicle_id is not None:
            await self._require_vehicle(data.vehicle_id)
        geofence = Geofence(
            id=geofence_id or uuid4(),
            name=data.name,
            description=data.description,
            vehicle_id=data.vehicle_id,
            dwell_seconds=data.dwell_seconds,
            notify_on_enter=data.notify_on_enter,
            notify_on_exit=data.notify_on_exit,
            is_active=True,
        )
        _apply_geometry(
            geofence,
            shape=data.shape,
            center_latitude=data.center_latitude,
            center_longitude=data.center_longitude,
            radius_meters=data.radius_meters,
            vertices=data.vertices,
        )
        self._geofences.add(geofence)
        self._audit.record(
            AuditAction.GEOFENCE_CREATE,
            resource_type="geofence",
            resource_id=geofence.id,
            details={"shape": geofence.shape.value, "name": geofence.name},
        )
        await commit_session(self._session)
        await self._session.refresh(geofence)
        return GeofenceRead.from_geofence(geofence)

    async def get(self, geofence_id: UUID) -> GeofenceRead:
        return GeofenceRead.from_geofence(await self._require(geofence_id))

    async def list(
        self,
        *,
        page: int,
        page_size: int,
        is_active: bool | None = None,
        vehicle_id: UUID | None = None,
        shape: GeofenceShape | None = None,
        search: str | None = None,
    ) -> Page[GeofenceRead]:
        geofences, total = await self._geofences.list_page(
            is_active=is_active,
            vehicle_id=vehicle_id,
            shape=shape,
            search=search,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return build_page(
            [GeofenceRead.from_geofence(geofence) for geofence in geofences], total, page, page_size
        )

    async def update(self, geofence_id: UUID, data: GeofenceUpdate) -> GeofenceRead:
        geofence = await self._require(geofence_id, for_update=True)
        if data.expected_updated_at not in (None, geofence.updated_at):
            raise StaleUpdateError
        reset_states = False
        if data.name is not None:
            geofence.name = data.name
        if "description" in data.model_fields_set:
            geofence.description = data.description
        if data.dwell_seconds is not None:
            geofence.dwell_seconds = data.dwell_seconds
        if data.notify_on_enter is not None:
            geofence.notify_on_enter = data.notify_on_enter
        if data.notify_on_exit is not None:
            geofence.notify_on_exit = data.notify_on_exit
        if "vehicle_id" in data.model_fields_set and data.vehicle_id != geofence.vehicle_id:
            if data.vehicle_id is not None:
                await self._require_vehicle(data.vehicle_id)
            geofence.vehicle_id = data.vehicle_id
            reset_states = True
        if data.shape is not None:
            _apply_geometry(
                geofence,
                shape=data.shape,
                center_latitude=data.center_latitude,
                center_longitude=data.center_longitude,
                radius_meters=data.radius_meters,
                vertices=data.vertices,
            )
            reset_states = True
        if reset_states:
            await self._geofences.reset_states(geofence.id)
        self._audit.record(
            AuditAction.GEOFENCE_UPDATE,
            resource_type="geofence",
            resource_id=geofence.id,
            details={"fields": sorted(data.model_fields_set - {"expected_updated_at"})},
        )
        await commit_session(self._session)
        await self._session.refresh(geofence)
        return GeofenceRead.from_geofence(geofence)

    async def deactivate(self, geofence_id: UUID) -> GeofenceRead:
        """Stop evaluating a geofence. Repeating the call changes nothing."""
        geofence = await self._require(geofence_id, for_update=True)
        if geofence.is_active:
            geofence.is_active = False
            geofence.deactivated_at = datetime.now(UTC)
            self._audit.record(
                AuditAction.GEOFENCE_DEACTIVATE,
                resource_type="geofence",
                resource_id=geofence.id,
            )
            await commit_session(self._session)
            await self._session.refresh(geofence)
        else:
            await self._session.rollback()
            geofence = await self._require(geofence_id)
        return GeofenceRead.from_geofence(geofence)

    async def activate(self, geofence_id: UUID) -> GeofenceRead:
        """Resume evaluation from a clean slate (stale per-vehicle state is dropped)."""
        geofence = await self._require(geofence_id, for_update=True)
        if not geofence.is_active:
            geofence.is_active = True
            geofence.deactivated_at = None
            await self._geofences.reset_states(geofence.id)
            self._audit.record(
                AuditAction.GEOFENCE_ACTIVATE,
                resource_type="geofence",
                resource_id=geofence.id,
            )
            await commit_session(self._session)
            await self._session.refresh(geofence)
        else:
            await self._session.rollback()
            geofence = await self._require(geofence_id)
        return GeofenceRead.from_geofence(geofence)

    async def delete(self, geofence_id: UUID) -> None:
        """Delete the geofence and its states; alerts keep their history."""
        geofence = await self._require(geofence_id, for_update=True)
        await self._geofences.delete(geofence)
        self._audit.record(
            AuditAction.GEOFENCE_DELETE,
            resource_type="geofence",
            resource_id=geofence.id,
            details={"name": geofence.name},
        )
        await commit_session(self._session)

    async def list_states(
        self,
        geofence_id: UUID,
        *,
        page: int,
        page_size: int,
        zone_state: ZoneState | None = None,
    ) -> Page[GeofenceStateRead]:
        await self._require(geofence_id)
        states, total = await self._geofences.list_states(
            geofence_id, zone_state=zone_state, offset=(page - 1) * page_size, limit=page_size
        )
        return build_page(
            [GeofenceStateRead.from_state(state) for state in states], total, page, page_size
        )
