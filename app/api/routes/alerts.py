"""Alert endpoints: list, inspect, acknowledge and resolve operational alerts.

Alerts are raised by the evaluation worker (geofence enter/exit, route
deviation) and the alert monitor (vehicle inactivity); the API only reads them
and moves them through ``open -> acknowledged -> resolved``.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Query
from pydantic import AwareDatetime

from app.api.dependencies import AlertServiceDep
from app.api.pagination import PageNumber
from app.api.security import require_permission
from app.models.enums import AlertSeverity, AlertStatus, AlertType
from app.schemas.alert import AlertAction, AlertDetail, AlertRead
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.security.permissions import Permission

router = APIRouter(prefix="/alerts", tags=["alerts"])

_READ = [Depends(require_permission(Permission.ALERT_READ))]
_ACKNOWLEDGE = [Depends(require_permission(Permission.ALERT_ACKNOWLEDGE))]
_RESOLVE = [Depends(require_permission(Permission.ALERT_RESOLVE))]

_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "The alert does not exist."},
}


@router.get(
    "",
    response_model=Page[AlertRead],
    summary="List alerts, newest first",
    dependencies=_READ,
)
async def list_alerts(
    service: AlertServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    status_filter: Annotated[AlertStatus | None, Query(alias="status")] = None,
    type_filter: Annotated[AlertType | None, Query(alias="type")] = None,
    severity: AlertSeverity | None = None,
    vehicle_id: UUID | None = None,
    shipment_id: UUID | None = None,
    geofence_id: UUID | None = None,
    created_from: Annotated[
        AwareDatetime | None,
        Query(description="Inclusive lower bound on creation time (with offset)."),
    ] = None,
    created_to: Annotated[
        AwareDatetime | None,
        Query(description="Inclusive upper bound on creation time (with offset)."),
    ] = None,
    unresolved_only: Annotated[
        bool, Query(description="Only open and acknowledged alerts.")
    ] = False,
) -> Page[AlertRead]:
    return await service.list(
        page=page,
        page_size=page_size,
        status=status_filter,
        type=type_filter,
        severity=severity,
        vehicle_id=vehicle_id,
        shipment_id=shipment_id,
        geofence_id=geofence_id,
        created_from=created_from,
        created_to=created_to,
        unresolved_only=unresolved_only,
    )


@router.get(
    "/{alert_id}",
    response_model=AlertDetail,
    summary="Get an alert with its status history",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def get_alert(alert_id: UUID, service: AlertServiceDep) -> AlertDetail:
    return await service.get(alert_id)


@router.post(
    "/{alert_id}/acknowledge",
    response_model=AlertDetail,
    summary="Acknowledge an open alert",
    description="Repeating the call on an acknowledged alert changes nothing.",
    dependencies=_ACKNOWLEDGE,
    responses={
        **_NOT_FOUND,
        409: {"model": ErrorResponse, "description": "The alert is already resolved."},
    },
)
async def acknowledge_alert(
    alert_id: UUID,
    service: AlertServiceDep,
    action: Annotated[AlertAction | None, Body()] = None,
) -> AlertDetail:
    return await service.acknowledge(alert_id, action or AlertAction())


@router.post(
    "/{alert_id}/resolve",
    response_model=AlertDetail,
    summary="Resolve an alert",
    description=(
        "Resolves an open or acknowledged alert. Repeating the call on a resolved alert "
        "changes nothing. A condition that persists after resolution can raise a new alert."
    ),
    dependencies=_RESOLVE,
    responses=_NOT_FOUND,
)
async def resolve_alert(
    alert_id: UUID,
    service: AlertServiceDep,
    action: Annotated[AlertAction | None, Body()] = None,
) -> AlertDetail:
    return await service.resolve(alert_id, action or AlertAction())
