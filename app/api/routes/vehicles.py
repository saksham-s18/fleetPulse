"""Vehicle REST endpoints."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status

from app.api.dependencies import GpsHistoryServiceDep, VehicleServiceDep
from app.api.pagination import PageNumber
from app.api.security import require_permission
from app.models.enums import FuelType, VehicleStatus
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.schemas.gps_history import GpsHistoryQuery, GpsTelemetryRead
from app.schemas.vehicle import (
    VehicleCreate,
    VehicleRead,
    VehicleStatusUpdate,
    VehicleUpdate,
)
from app.security.permissions import Permission

router = APIRouter(prefix="/vehicles", tags=["vehicles"])

_HISTORY_ERROR_RESPONSES: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "The vehicle does not exist."},
    422: {"model": ErrorResponse, "description": "A path or query parameter failed validation."},
}


@router.post(
    "",
    response_model=VehicleRead,
    status_code=status.HTTP_201_CREATED,
    summary="Create a vehicle",
    dependencies=[Depends(require_permission(Permission.VEHICLE_WRITE))],
)
async def create_vehicle(
    payload: VehicleCreate,
    service: VehicleServiceDep,
) -> VehicleRead:
    return await service.create(payload)


@router.get(
    "",
    response_model=Page[VehicleRead],
    summary="List vehicles",
    dependencies=[Depends(require_permission(Permission.VEHICLE_READ))],
)
async def list_vehicles(
    service: VehicleServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    status_filter: Annotated[VehicleStatus | None, Query(alias="status")] = None,
    vehicle_type: Annotated[str | None, Query(min_length=1, max_length=50)] = None,
    fuel_type: FuelType | None = None,
    min_capacity_kg: Annotated[float | None, Query(ge=0, allow_inf_nan=False)] = None,
    has_driver: Annotated[bool | None, Query(description="Has a usual driver.")] = None,
    has_device: Annotated[bool | None, Query(description="Has a registered device.")] = None,
    q: Annotated[
        str | None,
        Query(min_length=1, max_length=32, description="Part of the registration number."),
    ] = None,
) -> Page[VehicleRead]:
    return await service.list(
        page=page,
        page_size=page_size,
        status=status_filter,
        vehicle_type=vehicle_type,
        fuel_type=fuel_type,
        min_capacity_kg=min_capacity_kg,
        has_driver=has_driver,
        has_device=has_device,
        search=q,
    )


@router.get(
    "/{vehicle_id}",
    response_model=VehicleRead,
    summary="Get a vehicle",
    dependencies=[Depends(require_permission(Permission.VEHICLE_READ))],
)
async def get_vehicle(
    vehicle_id: UUID,
    service: VehicleServiceDep,
) -> VehicleRead:
    return await service.get(vehicle_id)


@router.get(
    "/{vehicle_id}/locations/history",
    response_model=Page[GpsTelemetryRead],
    summary="Get a vehicle's GPS history",
    responses=_HISTORY_ERROR_RESPONSES,
    dependencies=[Depends(require_permission(Permission.HISTORY_READ))],
)
async def get_vehicle_location_history(
    vehicle_id: UUID,
    query: Annotated[GpsHistoryQuery, Query()],
    service: GpsHistoryServiceDep,
) -> Page[GpsTelemetryRead]:
    return await service.for_vehicle(vehicle_id, query)


@router.patch(
    "/{vehicle_id}",
    response_model=VehicleRead,
    summary="Update a vehicle",
    dependencies=[Depends(require_permission(Permission.VEHICLE_WRITE))],
)
async def update_vehicle(
    vehicle_id: UUID,
    payload: VehicleUpdate,
    service: VehicleServiceDep,
) -> VehicleRead:
    return await service.update(vehicle_id, payload)


@router.patch(
    "/{vehicle_id}/status",
    response_model=VehicleRead,
    summary="Change a vehicle's status",
    dependencies=[Depends(require_permission(Permission.VEHICLE_WRITE))],
)
async def update_vehicle_status(
    vehicle_id: UUID,
    payload: VehicleStatusUpdate,
    service: VehicleServiceDep,
) -> VehicleRead:
    return await service.update_status(vehicle_id, payload.status)
