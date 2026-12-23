"""Driver REST endpoints."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status

from app.api.dependencies import DriverServiceDep
from app.api.pagination import PageNumber
from app.api.security import require_permission
from app.models.enums import DriverAvailability, DriverStatus, LicenseStatus
from app.schemas.common import Page
from app.schemas.driver import (
    DriverCreate,
    DriverRead,
    DriverStatusUpdate,
    DriverUpdate,
)
from app.security.permissions import Permission

router = APIRouter(prefix="/drivers", tags=["drivers"])


@router.post(
    "",
    response_model=DriverRead,
    status_code=status.HTTP_201_CREATED,
    summary="Create a driver",
    dependencies=[Depends(require_permission(Permission.DRIVER_WRITE))],
)
async def create_driver(
    payload: DriverCreate,
    service: DriverServiceDep,
) -> DriverRead:
    return await service.create(payload)


@router.get(
    "",
    response_model=Page[DriverRead],
    summary="List drivers",
    dependencies=[Depends(require_permission(Permission.DRIVER_READ))],
)
async def list_drivers(
    service: DriverServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    status_filter: Annotated[DriverStatus | None, Query(alias="status")] = None,
    availability: DriverAvailability | None = None,
    license_status: Annotated[
        LicenseStatus | None,
        Query(description="`expiring` within the organization's `license_expiry_warning_days`."),
    ] = None,
    q: Annotated[
        str | None,
        Query(min_length=1, max_length=100, description="Part of name, license number or email."),
    ] = None,
) -> Page[DriverRead]:
    return await service.list(
        page=page,
        page_size=page_size,
        status=status_filter,
        availability=availability,
        license_status=license_status,
        search=q,
    )


@router.get(
    "/{driver_id}",
    response_model=DriverRead,
    summary="Get a driver",
    dependencies=[Depends(require_permission(Permission.DRIVER_READ))],
)
async def get_driver(
    driver_id: UUID,
    service: DriverServiceDep,
) -> DriverRead:
    return await service.get(driver_id)


@router.patch(
    "/{driver_id}",
    response_model=DriverRead,
    summary="Update a driver",
    dependencies=[Depends(require_permission(Permission.DRIVER_WRITE))],
)
async def update_driver(
    driver_id: UUID,
    payload: DriverUpdate,
    service: DriverServiceDep,
) -> DriverRead:
    return await service.update(driver_id, payload)


@router.patch(
    "/{driver_id}/status",
    response_model=DriverRead,
    summary="Change a driver's status",
    dependencies=[Depends(require_permission(Permission.DRIVER_WRITE))],
)
async def update_driver_status(
    driver_id: UUID,
    payload: DriverStatusUpdate,
    service: DriverServiceDep,
) -> DriverRead:
    return await service.update_status(driver_id, payload.status)
