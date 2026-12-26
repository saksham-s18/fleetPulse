"""Geofence endpoints: create, inspect, update, deactivate and delete geofences.

Geofences are evaluated asynchronously by the evaluation worker
(``python -m app.workers.evaluation_worker``); these endpoints only manage
definitions and report stored per-vehicle state, so they never sit on the GPS
ingestion path.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response, status

from app.api.dependencies import GeofenceServiceDep, IdempotencyServiceDep
from app.api.idempotency import (
    IDEMPOTENCY_REPLAYED_HEADER,
    IdempotencyKeyHeader,
    IdempotentResourceGoneError,
    idempotency_scope,
)
from app.api.pagination import PageNumber
from app.api.security import require_permission
from app.core.exceptions import NotFoundError
from app.models.enums import GeofenceShape, ZoneState
from app.schemas.common import Page
from app.schemas.errors import STALE_UPDATE, ErrorResponse
from app.schemas.geofence import (
    GeofenceCreate,
    GeofenceRead,
    GeofenceStateRead,
    GeofenceUpdate,
)
from app.security.permissions import Permission
from app.services.idempotency import Replay, request_fingerprint

router = APIRouter(prefix="/geofences", tags=["geofences"])

_READ = [Depends(require_permission(Permission.GEOFENCE_READ))]
_WRITE = [Depends(require_permission(Permission.GEOFENCE_WRITE))]
_CREATE_OPERATION = "geofence.create"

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
        400: {"model": ErrorResponse, "description": "Malformed Idempotency-Key."},
        404: {"model": ErrorResponse, "description": "The vehicle does not exist."},
        409: {
            "model": ErrorResponse,
            "description": "The geofence created under this Idempotency-Key was deleted "
            "(`idempotency_resource_gone`).",
        },
        422: {
            "model": ErrorResponse,
            "description": "The request failed validation, or the Idempotency-Key was "
            "already used for a different request (`idempotency_key_reused`).",
        },
    },
)
async def create_geofence(
    payload: GeofenceCreate,
    service: GeofenceServiceDep,
    idempotency: IdempotencyServiceDep,
    request: Request,
    response: Response,
    idempotency_key: IdempotencyKeyHeader = None,
) -> GeofenceRead:
    """Create a geofence.

    With an ``Idempotency-Key``, a resend of the same request returns the
    geofence created the first time (current state, ``Idempotent-Replayed:
    true``) instead of creating a duplicate that would raise duplicate alerts.
    """
    if idempotency_key is None:
        return await service.create(payload)
    outcome = await idempotency.begin(
        scope=idempotency_scope(_CREATE_OPERATION),
        key=idempotency_key,
        request_hash=request_fingerprint(
            request.method, request.url.path, payload.model_dump(mode="json")
        ),
        resource_type="geofence",
        status_code=status.HTTP_201_CREATED,
        operation=_CREATE_OPERATION,
    )
    if isinstance(outcome, Replay):
        response.headers[IDEMPOTENCY_REPLAYED_HEADER] = "true"
        try:
            return await service.get(outcome.resource_id)
        except NotFoundError:
            raise IdempotentResourceGoneError(
                "The geofence created with this Idempotency-Key no longer exists.",
                details={"geofence_id": str(outcome.resource_id)},
            ) from None
    return await service.create(payload, geofence_id=outcome.resource_id)


@router.get(
    "",
    response_model=Page[GeofenceRead],
    summary="List geofences, newest first",
    dependencies=_READ,
)
async def list_geofences(
    service: GeofenceServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    is_active: bool | None = None,
    vehicle_id: UUID | None = None,
    shape: GeofenceShape | None = None,
    q: Annotated[
        str | None, Query(min_length=1, max_length=100, description="Part of the name.")
    ] = None,
) -> Page[GeofenceRead]:
    return await service.list(
        page=page,
        page_size=page_size,
        is_active=is_active,
        vehicle_id=vehicle_id,
        shape=shape,
        search=q,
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
    responses={**_NOT_FOUND, **STALE_UPDATE, **_INVALID},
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
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    zone_state: Annotated[ZoneState | None, Query(alias="state")] = None,
) -> Page[GeofenceStateRead]:
    return await service.list_states(
        geofence_id, page=page, page_size=page_size, zone_state=zone_state
    )
