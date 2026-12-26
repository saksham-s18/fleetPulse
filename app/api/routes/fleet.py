"""Fleet workflows around vehicles and drivers.

Overviews, activity histories, deactivation, the vehicle's usual driver and
maintenance. Plain create/read/update stays in ``vehicles.py`` and
``drivers.py``.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response, params, status

from app.api.dependencies import (
    DriverPairingServiceDep,
    DriverServiceDep,
    FleetOverviewServiceDep,
    IdempotencyServiceDep,
    MaintenanceServiceDep,
    VehicleServiceDep,
)
from app.api.idempotency import (
    IDEMPOTENCY_REPLAYED_HEADER,
    IdempotencyKeyHeader,
    idempotency_scope,
)
from app.api.pagination import PageNumber
from app.api.security import CurrentPrincipalDep, require_permission
from app.models.enums import MaintenanceKind, MaintenanceStatus
from app.schemas.common import Page
from app.schemas.driver import DriverAvailabilityUpdate, DriverRead
from app.schemas.errors import ErrorResponse
from app.schemas.fleet import (
    ActivityRead,
    DriverOverview,
    FleetMaintenanceRead,
    MaintenanceCreate,
    MaintenanceDue,
    MaintenanceFinish,
    MaintenanceRead,
    MaintenanceSort,
    MaintenanceSummary,
    MaintenanceUpdate,
    PairingCreate,
    PairingRead,
    VehicleOverview,
)
from app.schemas.vehicle import VehicleRead
from app.security.permissions import Permission
from app.services.idempotency import Replay, request_fingerprint

vehicles = APIRouter(prefix="/vehicles", tags=["vehicles"])
drivers = APIRouter(prefix="/drivers", tags=["drivers"])
maintenance = APIRouter(tags=["maintenance"])

PageSize = Annotated[int, Query(ge=1, le=100)]


def _needs(*permissions: Permission) -> list[params.Depends]:
    return [Depends(require_permission(permission)) for permission in permissions]


_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "Not found in the caller's organization."}
}
_ERRORS: dict[int | str, dict[str, object]] = {
    **_NOT_FOUND,
    409: {"model": ErrorResponse, "description": "The current state does not allow this."},
}
_SCHEDULE = "maintenance.schedule"

# -- vehicles -------------------------------------------------------------------------


@vehicles.get(
    "/{vehicle_id}/overview",
    response_model=VehicleOverview,
    summary="A vehicle with its driver, device, last position and maintenance",
    description="Read from PostgreSQL. `last_position` is the newest stored position; "
    "`is_stale` follows the organization's `gps_stale_after_seconds`.",
    responses=_NOT_FOUND,
    dependencies=_needs(
        Permission.VEHICLE_READ,
        Permission.DRIVER_READ,
        Permission.DEVICE_READ,
        Permission.ASSIGNMENT_READ,
        Permission.LOCATION_READ,
    ),
)
async def get_vehicle_overview(
    vehicle_id: UUID, service: FleetOverviewServiceDep
) -> VehicleOverview:
    return await service.vehicle(vehicle_id)


@vehicles.get(
    "/{vehicle_id}/activity",
    response_model=Page[ActivityRead],
    summary="Everything that happened to a vehicle, newest first",
    description="Changes of the vehicle, its deliveries, drivers, maintenance and device. "
    "Credential events are included for callers with `device_credential:read`.",
    responses=_NOT_FOUND,
    dependencies=_needs(Permission.VEHICLE_READ, Permission.HISTORY_READ),
)
async def list_vehicle_activity(
    vehicle_id: UUID,
    service: FleetOverviewServiceDep,
    principal: CurrentPrincipalDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> Page[ActivityRead]:
    return await service.vehicle_activity(
        vehicle_id,
        page=page,
        page_size=page_size,
        include_credentials=principal.has_permission(Permission.DEVICE_CREDENTIAL_READ),
    )


@vehicles.post(
    "/{vehicle_id}/deactivate",
    response_model=VehicleRead,
    summary="Take a vehicle out of service",
    description="Refused while the vehicle has an active assignment. Ends the pairing with its "
    "driver; the device stays bound. Set the status to `active` to undo it.",
    responses=_ERRORS,
    dependencies=_needs(Permission.VEHICLE_WRITE),
)
async def deactivate_vehicle(vehicle_id: UUID, service: VehicleServiceDep) -> VehicleRead:
    return await service.deactivate(vehicle_id)


@vehicles.put(
    "/{vehicle_id}/driver",
    response_model=PairingRead,
    summary="Set the vehicle's usual driver",
    description="Replaces the current driver. A driver who already has another vehicle must be "
    "released from it first. Repeating the request changes nothing.",
    responses=_ERRORS,
    dependencies=_needs(Permission.ASSIGNMENT_WRITE),
)
async def set_vehicle_driver(
    vehicle_id: UUID, payload: PairingCreate, service: DriverPairingServiceDep
) -> PairingRead:
    return await service.assign(vehicle_id, payload.driver_id)


@vehicles.delete(
    "/{vehicle_id}/driver",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Release the vehicle's usual driver",
    responses=_NOT_FOUND,
    dependencies=_needs(Permission.ASSIGNMENT_WRITE),
)
async def release_vehicle_driver(vehicle_id: UUID, service: DriverPairingServiceDep) -> None:
    await service.release(vehicle_id)


@vehicles.get(
    "/{vehicle_id}/driver-history",
    response_model=Page[PairingRead],
    summary="The vehicle's usual drivers, newest first",
    responses=_NOT_FOUND,
    dependencies=_needs(Permission.ASSIGNMENT_READ),
)
async def list_vehicle_drivers(
    vehicle_id: UUID,
    service: DriverPairingServiceDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> Page[PairingRead]:
    return await service.vehicle_history(vehicle_id, page=page, page_size=page_size)


# -- drivers --------------------------------------------------------------------------


@drivers.get(
    "/{driver_id}/overview",
    response_model=DriverOverview,
    summary="A driver with their vehicle and current delivery",
    responses=_NOT_FOUND,
    dependencies=_needs(
        Permission.DRIVER_READ, Permission.VEHICLE_READ, Permission.ASSIGNMENT_READ
    ),
)
async def get_driver_overview(driver_id: UUID, service: FleetOverviewServiceDep) -> DriverOverview:
    return await service.driver(driver_id)


@drivers.get(
    "/{driver_id}/activity",
    response_model=Page[ActivityRead],
    summary="Everything that happened to a driver's record, newest first",
    responses=_NOT_FOUND,
    dependencies=_needs(Permission.DRIVER_READ, Permission.HISTORY_READ),
)
async def list_driver_activity(
    driver_id: UUID,
    service: FleetOverviewServiceDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> Page[ActivityRead]:
    return await service.driver_activity(driver_id, page=page, page_size=page_size)


@drivers.get(
    "/{driver_id}/vehicle-history",
    response_model=Page[PairingRead],
    summary="The vehicles a driver usually drove, newest first",
    responses=_NOT_FOUND,
    dependencies=_needs(Permission.ASSIGNMENT_READ),
)
async def list_driver_vehicles(
    driver_id: UUID,
    service: DriverPairingServiceDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> Page[PairingRead]:
    return await service.driver_history(driver_id, page=page, page_size=page_size)


@drivers.patch(
    "/{driver_id}/availability",
    response_model=DriverRead,
    summary="Change a driver's availability",
    description="Only `available` drivers can be assigned to deliveries. A running delivery is "
    "not affected.",
    responses=_NOT_FOUND,
    dependencies=_needs(Permission.DRIVER_AVAILABILITY_WRITE),
)
async def update_driver_availability(
    driver_id: UUID, payload: DriverAvailabilityUpdate, service: DriverServiceDep
) -> DriverRead:
    return await service.set_availability(driver_id, payload.availability)


@drivers.post(
    "/{driver_id}/deactivate",
    response_model=DriverRead,
    summary="Take a driver out of service",
    description="Refused while the driver has an active assignment. Ends the pairing with their "
    "vehicle. Set the status to `active` to undo it.",
    responses=_ERRORS,
    dependencies=_needs(Permission.DRIVER_WRITE),
)
async def deactivate_driver(driver_id: UUID, service: DriverServiceDep) -> DriverRead:
    return await service.deactivate(driver_id)


# -- maintenance ------------------------------------------------------------------------


@maintenance.get(
    "/maintenance",
    response_model=Page[FleetMaintenanceRead],
    summary="Maintenance of the whole fleet",
    description="Planned work by date by default; `sort=finished` with the statuses `completed` "
    "and `cancelled` is the service history.",
    dependencies=_needs(Permission.VEHICLE_READ),
)
async def list_fleet_maintenance(
    service: MaintenanceServiceDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
    maintenance_status: Annotated[
        list[MaintenanceStatus] | None, Query(alias="status", max_length=4)
    ] = None,
    due: MaintenanceDue | None = None,
    kind: MaintenanceKind | None = None,
    vehicle_id: UUID | None = None,
    q: Annotated[
        str | None,
        Query(min_length=1, max_length=100, description="Part of the title or registration."),
    ] = None,
    sort: MaintenanceSort = MaintenanceSort.SCHEDULED,
) -> Page[FleetMaintenanceRead]:
    return await service.list_fleet(
        statuses=maintenance_status or [],
        due=due,
        kind=kind,
        vehicle_id=vehicle_id,
        search=q,
        sort=sort,
        page=page,
        page_size=page_size,
    )


@maintenance.get(
    "/maintenance/summary",
    response_model=MaintenanceSummary,
    summary="How much maintenance is open in the fleet",
    dependencies=_needs(Permission.VEHICLE_READ),
)
async def get_maintenance_summary(service: MaintenanceServiceDep) -> MaintenanceSummary:
    return await service.summary()


@maintenance.get(
    "/maintenance/{maintenance_id}",
    response_model=FleetMaintenanceRead,
    summary="One maintenance record with its vehicle",
    responses=_NOT_FOUND,
    dependencies=_needs(Permission.VEHICLE_READ),
)
async def get_maintenance(
    maintenance_id: UUID, service: MaintenanceServiceDep
) -> FleetMaintenanceRead:
    return await service.read(maintenance_id)


@maintenance.patch(
    "/maintenance/{maintenance_id}",
    response_model=FleetMaintenanceRead,
    summary="Change or reschedule maintenance that is not finished",
    description="A new date brings new reminders.",
    responses=_ERRORS,
    dependencies=_needs(Permission.VEHICLE_WRITE),
)
async def update_maintenance(
    maintenance_id: UUID, payload: MaintenanceUpdate, service: MaintenanceServiceDep
) -> FleetMaintenanceRead:
    return await service.update(maintenance_id, payload)


@maintenance.post(
    "/vehicles/{vehicle_id}/maintenance",
    response_model=MaintenanceRead,
    status_code=status.HTTP_201_CREATED,
    summary="Schedule maintenance for a vehicle",
    responses={
        **_NOT_FOUND,
        422: {
            "model": ErrorResponse,
            "description": "Validation failed, or the Idempotency-Key was already used for a "
            "different request (`idempotency_key_reused`).",
        },
    },
    dependencies=_needs(Permission.VEHICLE_WRITE),
)
async def schedule_maintenance(
    vehicle_id: UUID,
    payload: MaintenanceCreate,
    service: MaintenanceServiceDep,
    idempotency: IdempotencyServiceDep,
    request: Request,
    response: Response,
    idempotency_key: IdempotencyKeyHeader = None,
) -> MaintenanceRead:
    if idempotency_key is None:
        return await service.schedule(vehicle_id, payload)
    outcome = await idempotency.begin(
        scope=idempotency_scope(_SCHEDULE),
        key=idempotency_key,
        request_hash=request_fingerprint(
            request.method, request.url.path, payload.model_dump(mode="json")
        ),
        resource_type="maintenance",
        status_code=status.HTTP_201_CREATED,
        operation=_SCHEDULE,
    )
    if isinstance(outcome, Replay):
        response.headers[IDEMPOTENCY_REPLAYED_HEADER] = "true"
        return await service.get(outcome.resource_id)
    return await service.schedule(vehicle_id, payload, record_id=outcome.resource_id)


@maintenance.get(
    "/vehicles/{vehicle_id}/maintenance",
    response_model=Page[MaintenanceRead],
    summary="A vehicle's maintenance records, newest first",
    responses=_NOT_FOUND,
    dependencies=_needs(Permission.VEHICLE_READ),
)
async def list_maintenance(
    vehicle_id: UUID,
    service: MaintenanceServiceDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
    status_filter: Annotated[MaintenanceStatus | None, Query(alias="status")] = None,
) -> Page[MaintenanceRead]:
    return await service.list_for_vehicle(
        vehicle_id, status=status_filter, page=page, page_size=page_size
    )


@maintenance.post(
    "/maintenance/{maintenance_id}/start",
    response_model=MaintenanceRead,
    summary="Start scheduled maintenance",
    description="Sets the vehicle's status to `maintenance`. Refused during a delivery or while "
    "other maintenance is in progress.",
    responses=_ERRORS,
    dependencies=_needs(Permission.VEHICLE_WRITE),
)
async def start_maintenance(
    maintenance_id: UUID, service: MaintenanceServiceDep
) -> MaintenanceRead:
    return await service.start(maintenance_id)


@maintenance.post(
    "/maintenance/{maintenance_id}/complete",
    response_model=MaintenanceRead,
    summary="Complete maintenance and return the vehicle to service",
    responses=_ERRORS,
    dependencies=_needs(Permission.VEHICLE_WRITE),
)
async def complete_maintenance(
    maintenance_id: UUID,
    service: MaintenanceServiceDep,
    payload: MaintenanceFinish | None = None,
) -> MaintenanceRead:
    return await service.complete(maintenance_id, payload.notes if payload else None)


@maintenance.post(
    "/maintenance/{maintenance_id}/cancel",
    response_model=MaintenanceRead,
    summary="Cancel scheduled or running maintenance",
    responses=_ERRORS,
    dependencies=_needs(Permission.VEHICLE_WRITE),
)
async def cancel_maintenance(
    maintenance_id: UUID,
    service: MaintenanceServiceDep,
    payload: MaintenanceFinish | None = None,
) -> MaintenanceRead:
    return await service.cancel(maintenance_id, payload.notes if payload else None)
