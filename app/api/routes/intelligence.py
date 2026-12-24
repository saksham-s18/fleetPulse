"""Shipment and vehicle intelligence endpoints, and shipment route assignment.

Intelligence is computed by the evaluation worker and the alert monitor's
sweep; these endpoints only read it (and assign route plans to shipments), so
they never sit on the GPS ingestion path.

Authorization: access is decided by role permission and by the organization
the caller acts in. Every read goes through a vehicle or shipment of that
organization, so an id of another one answers 404 like an unknown id. Positions
need ``location:read``; trip and stop history ``history:read``, like GPS
history. Events about devices, their credentials, maintenance and drivers are
shown only to callers who may read those.
"""

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response, status

from app.api.dependencies import IntelligenceQueryServiceDep, RouteServiceDep
from app.api.pagination import PageNumber
from app.api.security import CurrentPrincipalDep, require_permission
from app.models.enums import TripStatus
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.schemas.intelligence import (
    IntelligenceEventRead,
    ShipmentIntelligenceRead,
    StopRead,
    TripDetailRead,
    TripRead,
    VehicleIntelligenceRead,
)
from app.schemas.route import ShipmentRouteAssign, ShipmentRouteRead
from app.security.permissions import Permission
from app.services.intelligence.events import EventType
from app.services.notifications.catalog import hidden_event_types

router = APIRouter(tags=["intelligence"])

_SHIPMENT_READ = [Depends(require_permission(Permission.SHIPMENT_READ))]
_SHIPMENT_WRITE = [Depends(require_permission(Permission.SHIPMENT_WRITE))]
_LOCATION_READ = [Depends(require_permission(Permission.LOCATION_READ))]
_HISTORY_READ = [Depends(require_permission(Permission.HISTORY_READ))]

PageSize = Annotated[int, Query(ge=1, le=100)]


def _not_found(what: str) -> dict[int | str, dict[str, object]]:
    return {404: {"model": ErrorResponse, "description": f"The {what} does not exist."}}


# -- shipment route -----------------------------------------------------------
@router.put(
    "/shipments/{shipment_id}/route",
    response_model=ShipmentRouteRead,
    summary="Assign a route plan to a shipment",
    dependencies=_SHIPMENT_WRITE,
    responses={
        **_not_found("shipment, route or revision"),
        409: {
            "model": ErrorResponse,
            "description": "The shipment is delivered/cancelled, or the route is inactive.",
        },
    },
)
async def assign_route(
    shipment_id: UUID, payload: ShipmentRouteAssign, service: RouteServiceDep
) -> ShipmentRouteRead:
    """Idempotent: assigning the revision already assigned changes nothing.

    Assigning another route (or revision) ends the previous assignment, which
    stays in the route history. ETA and deviation use the new plan from the
    next GPS event.
    """
    return await service.assign(shipment_id, payload)


@router.delete(
    "/shipments/{shipment_id}/route",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Remove a shipment's route plan",
    dependencies=_SHIPMENT_WRITE,
    responses=_not_found("shipment or its route"),
)
async def unassign_route(shipment_id: UUID, service: RouteServiceDep) -> Response:
    """ETA and deviation fall back to the straight origin-destination line."""
    await service.unassign(shipment_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get(
    "/shipments/{shipment_id}/route",
    response_model=ShipmentRouteRead,
    summary="Get a shipment's current route plan",
    dependencies=_SHIPMENT_READ,
    responses=_not_found("shipment or its route"),
)
async def get_shipment_route(shipment_id: UUID, service: RouteServiceDep) -> ShipmentRouteRead:
    return await service.current_for_shipment(shipment_id)


@router.get(
    "/shipments/{shipment_id}/route-history",
    response_model=Page[ShipmentRouteRead],
    summary="List a shipment's route assignments, newest first",
    dependencies=_SHIPMENT_READ,
    responses=_not_found("shipment"),
)
async def shipment_route_history(
    shipment_id: UUID,
    service: RouteServiceDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> Page[ShipmentRouteRead]:
    return await service.history_for_shipment(shipment_id, page=page, page_size=page_size)


# -- shipment intelligence ------------------------------------------------------
@router.get(
    "/shipments/{shipment_id}/intelligence",
    response_model=ShipmentIntelligenceRead,
    summary="ETA, delay status and route progress of a shipment, with explanations",
    dependencies=_SHIPMENT_READ,
    responses=_not_found("shipment"),
)
async def shipment_intelligence(
    shipment_id: UUID, service: IntelligenceQueryServiceDep
) -> ShipmentIntelligenceRead:
    return await service.shipment(shipment_id)


@router.get(
    "/shipments/{shipment_id}/intelligence/events",
    response_model=Page[IntelligenceEventRead],
    summary="Intelligence events of a shipment, newest first",
    dependencies=_SHIPMENT_READ,
    responses=_not_found("shipment"),
)
async def shipment_events(
    shipment_id: UUID,
    service: IntelligenceQueryServiceDep,
    principal: CurrentPrincipalDep,
    event_type: EventType | None = None,
    since: datetime | None = None,
    page: PageNumber = 1,
    page_size: PageSize = 50,
) -> Page[IntelligenceEventRead]:
    return await service.events(
        shipment_id=shipment_id,
        event_type=None if event_type is None else event_type.value,
        since=since,
        hidden=hidden_event_types(principal.permissions),
        page=page,
        page_size=page_size,
    )


# -- vehicle intelligence ---------------------------------------------------------
@router.get(
    "/vehicles/{vehicle_id}/intelligence",
    response_model=VehicleIntelligenceRead,
    summary="Movement state, current trip and stop of a vehicle",
    dependencies=_LOCATION_READ,
    responses=_not_found("vehicle"),
)
async def vehicle_intelligence(
    vehicle_id: UUID, service: IntelligenceQueryServiceDep
) -> VehicleIntelligenceRead:
    return await service.vehicle(vehicle_id)


@router.get(
    "/vehicles/{vehicle_id}/intelligence/events",
    response_model=Page[IntelligenceEventRead],
    summary="Intelligence events of a vehicle, newest first",
    dependencies=_HISTORY_READ,
    responses=_not_found("vehicle"),
)
async def vehicle_events(
    vehicle_id: UUID,
    service: IntelligenceQueryServiceDep,
    principal: CurrentPrincipalDep,
    event_type: EventType | None = None,
    since: datetime | None = None,
    page: PageNumber = 1,
    page_size: PageSize = 50,
) -> Page[IntelligenceEventRead]:
    return await service.events(
        vehicle_id=vehicle_id,
        event_type=None if event_type is None else event_type.value,
        since=since,
        hidden=hidden_event_types(principal.permissions),
        page=page,
        page_size=page_size,
    )


@router.get(
    "/vehicles/{vehicle_id}/trips",
    response_model=Page[TripRead],
    summary="Trip history of a vehicle, newest first",
    dependencies=_HISTORY_READ,
    responses=_not_found("vehicle"),
)
async def vehicle_trips(
    vehicle_id: UUID,
    service: IntelligenceQueryServiceDep,
    trip_status: Annotated[TripStatus | None, Query(alias="status")] = None,
    since: datetime | None = None,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> Page[TripRead]:
    return await service.trips(
        vehicle_id, status=trip_status, since=since, page=page, page_size=page_size
    )


@router.get(
    "/vehicles/{vehicle_id}/stops",
    response_model=Page[StopRead],
    summary="Stop history of a vehicle, newest first",
    dependencies=_HISTORY_READ,
    responses=_not_found("vehicle"),
)
async def vehicle_stops(
    vehicle_id: UUID,
    service: IntelligenceQueryServiceDep,
    prolonged: bool | None = None,
    since: datetime | None = None,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> Page[StopRead]:
    return await service.stops(
        vehicle_id, prolonged=prolonged, since=since, page=page, page_size=page_size
    )


@router.get(
    "/trips/{trip_id}",
    response_model=TripDetailRead,
    summary="One trip with its stops",
    dependencies=_HISTORY_READ,
    responses=_not_found("trip"),
)
async def get_trip(trip_id: UUID, service: IntelligenceQueryServiceDep) -> TripDetailRead:
    return await service.trip(trip_id)
