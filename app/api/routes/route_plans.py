"""Route plan endpoints: create, list, inspect, update metadata and revise routes.

A route's plan (stops, path, planned distance and duration) is immutable per
revision; ``POST /routes/{id}/revisions`` creates the next one. A route that a
shipment used is never deleted - it is deactivated (``PATCH {"is_active": false}``)
- because shipments keep referring to the revision they were planned with.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Path, Query, Request, Response, status

from app.api.dependencies import IdempotencyServiceDep, RouteServiceDep
from app.api.idempotency import (
    IDEMPOTENCY_REPLAYED_HEADER,
    IdempotencyKeyHeader,
    IdempotentResourceGoneError,
    idempotency_scope,
)
from app.api.pagination import PageNumber
from app.api.security import require_permission
from app.core.exceptions import NotFoundError
from app.schemas.common import Page
from app.schemas.errors import STALE_UPDATE, ErrorResponse
from app.schemas.route import (
    RouteCreate,
    RouteRead,
    RouteRevise,
    RouteRevisionRead,
    RouteUpdate,
    RouteUse,
)
from app.security.permissions import Permission
from app.services.idempotency import Replay, request_fingerprint

router = APIRouter(prefix="/routes", tags=["routes"])

_READ = [Depends(require_permission(Permission.ROUTE_READ))]
_WRITE = [Depends(require_permission(Permission.ROUTE_WRITE))]
_CREATE_OPERATION = "route.create"

_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "The route (or revision) does not exist."},
}
_BAD_PLAN: dict[int | str, dict[str, object]] = {
    400: {
        "model": ErrorResponse,
        "description": "The plan is not usable (e.g. coincident stops, a path that misses "
        "a waypoint).",
    },
    422: {"model": ErrorResponse, "description": "The request failed validation."},
}


@router.post(
    "",
    response_model=RouteRead,
    status_code=status.HTTP_201_CREATED,
    summary="Create a route with its first revision",
    dependencies=_WRITE,
    responses={
        **_BAD_PLAN,
        409: {
            "model": ErrorResponse,
            "description": "The route created under this Idempotency-Key no longer exists.",
        },
    },
)
async def create_route(
    payload: RouteCreate,
    service: RouteServiceDep,
    idempotency: IdempotencyServiceDep,
    request: Request,
    response: Response,
    idempotency_key: IdempotencyKeyHeader = None,
) -> RouteRead:
    """Create a route. Distance and duration are computed by the server.

    With an ``Idempotency-Key``, a resend returns the route created the first
    time (``Idempotent-Replayed: true``) instead of a duplicate.
    """
    if idempotency_key is None:
        return await service.create(payload)
    outcome = await idempotency.begin(
        scope=idempotency_scope(_CREATE_OPERATION),
        key=idempotency_key,
        request_hash=request_fingerprint(
            request.method, request.url.path, payload.model_dump(mode="json")
        ),
        resource_type="route",
        status_code=status.HTTP_201_CREATED,
        operation=_CREATE_OPERATION,
    )
    if isinstance(outcome, Replay):
        response.headers[IDEMPOTENCY_REPLAYED_HEADER] = "true"
        try:
            return await service.get(outcome.resource_id)
        except NotFoundError:
            raise IdempotentResourceGoneError(
                "The route created with this Idempotency-Key no longer exists.",
                details={"route_id": str(outcome.resource_id)},
            ) from None
    return await service.create(payload, route_id=outcome.resource_id)


@router.get(
    "",
    response_model=Page[RouteRead],
    summary="List routes, newest first (plans omitted)",
    dependencies=_READ,
)
async def list_routes(
    service: RouteServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    is_active: bool | None = None,
    q: Annotated[
        str | None, Query(min_length=1, max_length=100, description="Part of the name.")
    ] = None,
) -> Page[RouteRead]:
    return await service.list(page=page, page_size=page_size, is_active=is_active, search=q)


@router.get(
    "/{route_id}",
    response_model=RouteRead,
    summary="Get a route with its current plan",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def get_route(route_id: UUID, service: RouteServiceDep) -> RouteRead:
    return await service.get(route_id)


@router.patch(
    "/{route_id}",
    response_model=RouteRead,
    summary="Update a route's name, description or active flag",
    responses={**_NOT_FOUND, **_BAD_PLAN},
    dependencies=_WRITE,
)
async def update_route(route_id: UUID, payload: RouteUpdate, service: RouteServiceDep) -> RouteRead:
    return await service.update(route_id, payload)


@router.delete(
    "/{route_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete a route that no shipment ever used",
    responses={
        **_NOT_FOUND,
        409: {"model": ErrorResponse, "description": "A shipment uses or used the route."},
    },
    dependencies=_WRITE,
)
async def delete_route(route_id: UUID, service: RouteServiceDep) -> None:
    await service.delete(route_id)


@router.get(
    "/{route_id}/shipments",
    response_model=Page[RouteUse],
    summary="Shipments that follow or followed the route, newest first",
    description="A vehicle follows a route by carrying a shipment that is planned with it.",
    responses=_NOT_FOUND,
    dependencies=[
        *_READ,
        Depends(require_permission(Permission.SHIPMENT_READ)),
        Depends(require_permission(Permission.VEHICLE_READ)),
    ],
)
async def list_route_shipments(
    route_id: UUID,
    service: RouteServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    active: Annotated[
        bool | None, Query(description="Only current (true) or only past (false) use.")
    ] = None,
) -> Page[RouteUse]:
    return await service.shipments(route_id, active=active, page=page, page_size=page_size)


@router.post(
    "/{route_id}/revisions",
    response_model=RouteRevisionRead,
    status_code=status.HTTP_201_CREATED,
    summary="Re-plan a route (creates the next revision)",
    responses={**_NOT_FOUND, **STALE_UPDATE, **_BAD_PLAN},
    dependencies=_WRITE,
)
async def add_revision(
    route_id: UUID, payload: RouteRevise, service: RouteServiceDep
) -> RouteRevisionRead:
    """Shipments keep their assigned revision until they are re-assigned."""
    return await service.add_revision(route_id, payload)


@router.get(
    "/{route_id}/revisions/{revision}",
    response_model=RouteRevisionRead,
    summary="Get one revision of a route",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def get_revision(
    route_id: UUID,
    service: RouteServiceDep,
    revision: Annotated[int, Path(ge=1, le=1_000_000)],
) -> RouteRevisionRead:
    return await service.get_revision(route_id, revision)
