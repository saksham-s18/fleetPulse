"""Shipment REST endpoints."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, status

from app.api.dependencies import GpsHistoryServiceDep, ShipmentServiceDep
from app.models.enums import ShipmentStatus
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.schemas.gps_history import GpsHistoryQuery, GpsTelemetryRead
from app.schemas.shipment import (
    ShipmentCreate,
    ShipmentRead,
    ShipmentStatusUpdate,
    ShipmentUpdate,
)

router = APIRouter(prefix="/shipments", tags=["shipments"])

_HISTORY_ERROR_RESPONSES: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "The shipment does not exist."},
    422: {"model": ErrorResponse, "description": "A path or query parameter failed validation."},
}


@router.post(
    "",
    response_model=ShipmentRead,
    status_code=status.HTTP_201_CREATED,
    summary="Create a shipment",
)
async def create_shipment(
    payload: ShipmentCreate,
    service: ShipmentServiceDep,
) -> ShipmentRead:
    return await service.create(payload)


@router.get(
    "",
    response_model=Page[ShipmentRead],
    summary="List shipments",
)
async def list_shipments(
    service: ShipmentServiceDep,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    status_filter: Annotated[ShipmentStatus | None, Query(alias="status")] = None,
) -> Page[ShipmentRead]:
    return await service.list(
        page=page,
        page_size=page_size,
        status=status_filter,
    )


@router.get(
    "/{shipment_id}",
    response_model=ShipmentRead,
    summary="Get a shipment",
)
async def get_shipment(
    shipment_id: UUID,
    service: ShipmentServiceDep,
) -> ShipmentRead:
    return await service.get(shipment_id)


@router.get(
    "/{shipment_id}/locations/history",
    response_model=Page[GpsTelemetryRead],
    summary="Get a shipment's GPS history",
    responses=_HISTORY_ERROR_RESPONSES,
)
async def get_shipment_location_history(
    shipment_id: UUID,
    query: Annotated[GpsHistoryQuery, Query()],
    service: GpsHistoryServiceDep,
) -> Page[GpsTelemetryRead]:
    return await service.for_shipment(shipment_id, query)


@router.patch(
    "/{shipment_id}",
    response_model=ShipmentRead,
    summary="Update a shipment",
)
async def update_shipment(
    shipment_id: UUID,
    payload: ShipmentUpdate,
    service: ShipmentServiceDep,
) -> ShipmentRead:
    return await service.update(shipment_id, payload)


@router.patch(
    "/{shipment_id}/status",
    response_model=ShipmentRead,
    summary="Change a shipment's status",
)
async def update_shipment_status(
    shipment_id: UUID,
    payload: ShipmentStatusUpdate,
    service: ShipmentServiceDep,
) -> ShipmentRead:
    return await service.update_status(shipment_id, payload.status)
