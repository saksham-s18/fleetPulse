"""Analytics of the caller's organization, and the same figures as CSV files.

Every endpoint needs ``analytics:read`` and, in addition, the read permission
of each kind of data that its answer shows. The formulas are documented in
``docs/analytics.md``.
"""

from datetime import date
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response, params

from app.api.dependencies import AnalyticsServiceDep, ReportExporterDep
from app.api.pagination import PageNumber
from app.api.security import CurrentPrincipalDep, require_permission
from app.models.enums import ReportKind, VehicleStatus
from app.schemas.analytics import (
    DriverAnalytics,
    DriverReport,
    FleetAnalytics,
    Overview,
    RouteAnalytics,
    ShipmentAnalytics,
    ShipmentReport,
    Trends,
    VehicleReport,
)
from app.schemas.errors import ErrorResponse
from app.security.permissions import Permission
from app.services.analytics.exports import EXPORTS
from app.services.analytics.periods import Interval
from app.services.analytics.service import (
    DRIVER_SORTS,
    ROUTE_SORTS,
    VEHICLE_SORTS,
    AnalyticsQuery,
)

router = APIRouter(prefix="/analytics", tags=["analytics"])


def _needs(*permissions: Permission) -> list[params.Depends]:
    needed = (Permission.ANALYTICS_READ, *permissions)
    return [Depends(require_permission(permission)) for permission in needed]


type _Responses = dict[int | str, dict[str, Any]]
_LIMITS: _Responses = {
    422: {"model": ErrorResponse, "description": "Invalid period, filter or sort order."},
    503: {
        "model": ErrorResponse,
        "description": "The report took too long (`database_timeout`), or too many reports "
        "are being computed (`service_unavailable`). Retry, or choose a shorter period.",
    },
}
_NOT_FOUND: _Responses = {
    404: {"model": ErrorResponse, "description": "Not found in the caller's organization."},
    **_LIMITS,
}

# -- parameters --------------------------------------------------------------------
# Each endpoint declares only the filters that its figures really follow.


class Parameters:
    """The period; other groups of parameters are added to it."""

    def __init__(
        self,
        date_from: Annotated[
            date | None,
            Query(alias="from", description="First local day. Default: 30 days up to `to`."),
        ] = None,
        date_to: Annotated[
            date | None,
            Query(alias="to", description="Last local day, included. Default: today."),
        ] = None,
        timezone: Annotated[
            str | None,
            Query(
                max_length=64,
                description="IANA name that days are cut in. Default: the organization's.",
            ),
        ] = None,
    ) -> None:
        self.values: dict[str, Any] = {
            "date_from": date_from,
            "date_to": date_to,
            "timezone": timezone,
        }

    def query(self, **more: Any) -> AnalyticsQuery:
        return AnalyticsQuery(**self.values, **more)


PeriodDep = Annotated[Parameters, Depends()]
Compare = Annotated[
    bool, Query(description="Also answer for the period of the same length just before.")
]
VehicleId = Annotated[UUID | None, Query(description="Only this vehicle.")]
VehicleType = Annotated[str | None, Query(max_length=100, description="Only this type.")]
VehicleStatusNow = Annotated[
    VehicleStatus | None, Query(description="Only vehicles that have this status now.")
]
DriverId = Annotated[UUID | None, Query(description="Only this driver.")]
RouteId = Annotated[UUID | None, Query(description="Only this route.")]
PageSize = Annotated[int, Query(ge=1, le=100)]
IntervalChoice = Annotated[Interval, Query(description="Weeks start on Monday.")]


def _sort(allowed: tuple[str, ...]) -> Any:
    return Query(
        max_length=50,
        description=f"One of {', '.join(f'`{name}`' for name in allowed)}; "
        "a leading `-` sorts descending.",
    )


# -- reports ------------------------------------------------------------------------


@router.get(
    "/overview",
    response_model=Overview,
    summary="Key figures of a period next to those of the period before",
    dependencies=_needs(
        Permission.VEHICLE_READ,
        Permission.SHIPMENT_READ,
        Permission.DRIVER_READ,
        Permission.ROUTE_READ,
    ),
    responses=_LIMITS,
)
async def get_overview(service: AnalyticsServiceDep, period: PeriodDep) -> Overview:
    return await service.overview(period.query())


@router.get(
    "/fleet",
    response_model=FleetAnalytics,
    summary="Vehicle states now, and utilization in a period",
    description="`now` separates vehicles that are out of service, whose GPS is stale, and "
    "that verifiably stand still. `utilization_below` lists underutilized vehicles.",
    dependencies=_needs(Permission.VEHICLE_READ),
    responses=_LIMITS,
)
async def get_fleet(
    service: AnalyticsServiceDep,
    period: PeriodDep,
    compare: Compare = False,
    vehicle_id: VehicleId = None,
    vehicle_type: VehicleType = None,
    vehicle_status: VehicleStatusNow = None,
    driver_id: DriverId = None,
    utilization_below: Annotated[
        float | None, Query(ge=0, le=1, description="Only vehicles used less than this rate.")
    ] = None,
    sort: Annotated[str | None, _sort(VEHICLE_SORTS)] = None,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> FleetAnalytics:
    return await service.fleet(
        period.query(
            compare=compare,
            vehicle_id=vehicle_id,
            vehicle_type=vehicle_type,
            vehicle_status=vehicle_status,
            driver_id=driver_id,
            utilization_below=utilization_below,
            sort=sort,
            page=page,
            page_size=page_size,
        )
    )


@router.get(
    "/shipments",
    response_model=ShipmentAnalytics,
    summary="Shipment status now, and outcomes in a period",
    description="`now` counts by today's status; `current` counts what happened in the period, "
    "whatever the status became later. Every rate carries its numerator and denominator.",
    dependencies=_needs(Permission.SHIPMENT_READ),
    responses=_LIMITS,
)
async def get_shipments(
    service: AnalyticsServiceDep,
    period: PeriodDep,
    compare: Compare = False,
    vehicle_id: VehicleId = None,
    vehicle_type: VehicleType = None,
    vehicle_status: VehicleStatusNow = None,
    driver_id: DriverId = None,
    route_id: RouteId = None,
) -> ShipmentAnalytics:
    return await service.shipments(
        period.query(
            compare=compare,
            vehicle_id=vehicle_id,
            vehicle_type=vehicle_type,
            vehicle_status=vehicle_status,
            driver_id=driver_id,
            route_id=route_id,
        )
    )


@router.get(
    "/drivers",
    response_model=DriverAnalytics,
    summary="Driver availability and licences now, and deliveries in a period",
    description="A delivery counts for or against a driver only if that driver alone had the "
    "shipment, from before its deadline. There is no combined score.",
    dependencies=_needs(Permission.DRIVER_READ, Permission.SHIPMENT_READ),
    responses=_LIMITS,
)
async def get_drivers(
    service: AnalyticsServiceDep,
    period: PeriodDep,
    compare: Compare = False,
    driver_id: DriverId = None,
    sort: Annotated[str | None, _sort(DRIVER_SORTS)] = None,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> DriverAnalytics:
    return await service.drivers(
        period.query(
            compare=compare, driver_id=driver_id, sort=sort, page=page, page_size=page_size
        )
    )


@router.get(
    "/routes",
    response_model=RouteAnalytics,
    summary="Route use, punctuality and deviations, and where they cluster",
    dependencies=_needs(Permission.ROUTE_READ, Permission.SHIPMENT_READ, Permission.HISTORY_READ),
    responses=_LIMITS,
)
async def get_routes(
    service: AnalyticsServiceDep,
    period: PeriodDep,
    compare: Compare = False,
    vehicle_id: VehicleId = None,
    vehicle_type: VehicleType = None,
    vehicle_status: VehicleStatusNow = None,
    driver_id: DriverId = None,
    route_id: RouteId = None,
    sort: Annotated[str | None, _sort(ROUTE_SORTS)] = None,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> RouteAnalytics:
    return await service.routes(
        period.query(
            compare=compare,
            vehicle_id=vehicle_id,
            vehicle_type=vehicle_type,
            vehicle_status=vehicle_status,
            driver_id=driver_id,
            route_id=route_id,
            sort=sort,
            page=page,
            page_size=page_size,
        )
    )


@router.get(
    "/trends",
    response_model=Trends,
    summary="The main figures per day, week or month",
    description="The first and last bucket are cut at the period's ends. `is_complete` tells "
    "whether a bucket is over.",
    dependencies=_needs(
        Permission.VEHICLE_READ,
        Permission.SHIPMENT_READ,
        Permission.DRIVER_READ,
        Permission.ROUTE_READ,
    ),
    responses=_LIMITS,
)
async def get_trends(
    service: AnalyticsServiceDep,
    period: PeriodDep,
    interval: IntervalChoice = Interval.DAY,
    compare: Compare = False,
    vehicle_id: VehicleId = None,
    vehicle_type: VehicleType = None,
    vehicle_status: VehicleStatusNow = None,
    driver_id: DriverId = None,
) -> Trends:
    return await service.trends(
        period.query(
            interval=interval,
            compare=compare,
            vehicle_id=vehicle_id,
            vehicle_type=vehicle_type,
            vehicle_status=vehicle_status,
            driver_id=driver_id,
        )
    )


@router.get(
    "/vehicles/{vehicle_id}",
    response_model=VehicleReport,
    summary="One vehicle: state now, use and deliveries in a period, trend",
    dependencies=_needs(Permission.VEHICLE_READ, Permission.SHIPMENT_READ),
    responses=_NOT_FOUND,
)
async def get_vehicle(
    vehicle_id: UUID,
    service: AnalyticsServiceDep,
    period: PeriodDep,
    interval: IntervalChoice = Interval.DAY,
    compare: Compare = False,
) -> VehicleReport:
    return await service.vehicle(vehicle_id, period.query(interval=interval, compare=compare))


@router.get(
    "/drivers/{driver_id}",
    response_model=DriverReport,
    summary="One driver: licence and assignment now, deliveries in a period, trend",
    dependencies=_needs(Permission.DRIVER_READ, Permission.SHIPMENT_READ),
    responses=_NOT_FOUND,
)
async def get_driver(
    driver_id: UUID,
    service: AnalyticsServiceDep,
    period: PeriodDep,
    interval: IntervalChoice = Interval.DAY,
    compare: Compare = False,
) -> DriverReport:
    return await service.driver(driver_id, period.query(interval=interval, compare=compare))


@router.get(
    "/shipments/{shipment_id}",
    response_model=ShipmentReport,
    summary="One shipment from creation to delivery",
    description="`history_is_complete` is false when steps happened before status changes "
    "were recorded.",
    dependencies=_needs(Permission.SHIPMENT_READ, Permission.ASSIGNMENT_READ),
    responses=_NOT_FOUND,
)
async def get_shipment(shipment_id: UUID, service: AnalyticsServiceDep) -> ShipmentReport:
    return await service.shipment(shipment_id)


# -- files --------------------------------------------------------------------------


async def _may_export(report: ReportKind, request: Request, principal: CurrentPrincipalDep) -> None:
    for permission in sorted(EXPORTS[report].permissions):
        await require_permission(permission)(request, principal)


class CsvResponse(Response):
    media_type = "text/csv"


def csv_download(filename: str, content: bytes) -> CsvResponse:
    return CsvResponse(
        content, headers={"Content-Disposition": f'attachment; filename="{filename}"'}
    )


@router.get(
    "/exports/{report}",
    response_class=CsvResponse,
    summary="Download a report as CSV",
    description="One row per vehicle, driver, shipment or route. A report that is longer than "
    "`ANALYTICS_EXPORT_MAX_ROWS` is refused, never cut off. Text that a spreadsheet would run "
    "as a formula starts with an apostrophe. Every download is recorded in the audit log.",
    dependencies=[Depends(_may_export)],
    responses=_LIMITS,
)
async def export(
    report: ReportKind,
    exporter: ReportExporterDep,
    period: PeriodDep,
    vehicle_id: VehicleId = None,
    vehicle_type: VehicleType = None,
    vehicle_status: VehicleStatusNow = None,
    driver_id: DriverId = None,
    route_id: RouteId = None,
) -> CsvResponse:
    file = await exporter.download(
        report,
        period.query(
            vehicle_id=vehicle_id,
            vehicle_type=vehicle_type,
            vehicle_status=vehicle_status,
            driver_id=driver_id,
            route_id=route_id,
        ),
    )
    return csv_download(file.filename, file.content)
