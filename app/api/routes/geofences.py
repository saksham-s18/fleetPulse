"""Geofence endpoints: create, inspect, update, deactivate and delete geofences.

Geofences are evaluated asynchronously by the evaluation worker
(``python -m app.workers.evaluation_worker``); these endpoints only manage
definitions and report stored per-vehicle state, so they never sit on the GPS
ingestion path.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response, status

from app.api.dependencies import GeofenceServiceDep
from app.api.security import require_permission
from app.models.enums import GeofenceShape, ZoneState
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.schemas.geofence import (
    GeofenceCreate,
    GeofenceRead,
    GeofenceStateRead,
    GeofenceUpdate,
)
from app.security.permissions import Permission

router = APIRouter(prefix="/geofences", tags=["geofences"])

_READ = [Depends(require_permission(Permission.GEOFENCE_READ))]
_WRITE = [Depends(require_permission(Permission.GEOFENCE_WRITE))]

_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "The geofence does not exist."},
}
_INVALID: dict[int | str, dict[str, object]] = {
    422: {"model": ErrorResponse, "description": "The request failed validation."},
}


@router.post(
    "",
    response_model=GeofenceRead,
    status_code=status.HTTP_201_CREATED,
    summary="Create a circular or polygonal geofence",
    dependencies=_WRITE,
    responses={
        404: {"model": ErrorResponse, "description": "The vehicle does not exist."},
        **_INVALID,
    },
)
async def create_geofence(payload: GeofenceCreate, service: GeofenceServiceDep) -> GeofenceRead:
    return await service.create(payload)


@router.get(
    "",
    response_model=Page[GeofenceRead],
    summary="List geofences, newest first",
    dependencies=_READ,
)
async def list_geofences(
    service: GeofenceServiceDep,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    is_active: bool | None = None,
    vehicle_id: UUID | None = None,
    shape: GeofenceShape | None = None,
) -> Page[GeofenceRead]:
    return await service.list(
        page=page, page_size=page_size, is_active=is_active, vehicle_id=vehicle_id, shape=shape
    )


@router.get(
    "/{geofence_id}",
    response_model=GeofenceRead,
    summary="Get a geofence",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def get_geofence(geofence_id: UUID, service: GeofenceServiceDep) -> GeofenceRead:
    return await service.get(geofence_id)


@router.patch(
    "/{geofence_id}",
    response_model=GeofenceRead,
    summary="Update a geofence",
    responses={**_NOT_FOUND, **_INVALID},
    dependencies=_WRITE,
)
async def update_geofence(
    geofence_id: UUID, payload: GeofenceUpdate, service: GeofenceServiceDep
) -> GeofenceRead:
    return await service.update(geofence_id, payload)


@router.post(
    "/{geofence_id}/deactivate",
    response_model=GeofenceRead,
    summary="Stop evaluating a geofence",
    responses=_NOT_FOUND,
    dependencies=_WRITE,
)
async def deactivate_geofence(geofence_id: UUID, service: GeofenceServiceDep) -> GeofenceRead:
    return await service.deactivate(geofence_id)


@router.post(
    "/{geofence_id}/activate",
    response_model=GeofenceRead,
    summary="Resume evaluating a geofence from a clean state",
    responses=_NOT_FOUND,
    dependencies=_WRITE,
)
async def activate_geofence(geofence_id: UUID, service: GeofenceServiceDep) -> GeofenceRead:
    return await service.activate(geofence_id)


@router.delete(
    "/{geofence_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete a geofence (its alerts are kept)",
    responses=_NOT_FOUND,
    dependencies=_WRITE,
)
async def delete_geofence(geofence_id: UUID, service: GeofenceServiceDep) -> Response:
    await service.delete(geofence_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get(
    "/{geofence_id}/vehicles",
    response_model=Page[GeofenceStateRead],
    summary="Vehicles the evaluator has seen for this geofence, with their zone state",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def list_geofence_vehicle_states(
    geofence_id: UUID,
    service: GeofenceServiceDep,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    zone_state: Annotated[ZoneState | None, Query(alias="state")] = None,
) -> Page[GeofenceStateRead]:
    return await service.list_states(
        geofence_id, page=page, page_size=page_size, zone_state=zone_state
    )
