"""Scheduled analytics reports: configuration, runs and their files."""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response, params, status

from app.api.dependencies import ReportScheduleServiceDep
from app.api.pagination import PageNumber
from app.api.routes.analytics import CsvResponse, csv_download
from app.api.security import require_permission
from app.models.enums import ReportRunStatus
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.schemas.report import (
    ReportRunRead,
    ReportScheduleCreate,
    ReportScheduleRead,
    ReportScheduleUpdate,
)
from app.security.permissions import Permission

router = APIRouter(prefix="/analytics", tags=["analytics"])

_READ: list[params.Depends] = [Depends(require_permission(Permission.ANALYTICS_READ))]
_MANAGE: list[params.Depends] = [Depends(require_permission(Permission.REPORT_MANAGE))]
_NOT_FOUND: dict[int | str, dict[str, Any]] = {
    404: {"model": ErrorResponse, "description": "Not found in the caller's organization."}
}
PageSize = Annotated[int, Query(ge=1, le=100)]


@router.get(
    "/report-schedules",
    response_model=Page[ReportScheduleRead],
    summary="List the organization's scheduled reports",
    dependencies=_READ,
)
async def list_schedules(
    service: ReportScheduleServiceDep, page: PageNumber = 1, page_size: PageSize = 20
) -> Page[ReportScheduleRead]:
    return await service.page(page=page, page_size=page_size)


@router.post(
    "/report-schedules",
    response_model=ReportScheduleRead,
    status_code=status.HTTP_201_CREATED,
    summary="Schedule a daily, weekly or monthly report",
    description="Switched off, and without e-mail, unless asked for. The report covers the "
    "complete day, week (Monday to Sunday) or month before it runs, in the organization's "
    "time zone. The notification worker produces it.",
    dependencies=_MANAGE,
    responses={
        409: {"model": ErrorResponse, "description": "The organization has too many schedules."}
    },
)
async def create_schedule(
    payload: ReportScheduleCreate, service: ReportScheduleServiceDep
) -> ReportScheduleRead:
    return await service.create(payload)


@router.get(
    "/report-schedules/{schedule_id}",
    response_model=ReportScheduleRead,
    summary="Get a scheduled report",
    dependencies=_READ,
    responses=_NOT_FOUND,
)
async def get_schedule(schedule_id: UUID, service: ReportScheduleServiceDep) -> ReportScheduleRead:
    return await service.get(schedule_id)


@router.patch(
    "/report-schedules/{schedule_id}",
    response_model=ReportScheduleRead,
    summary="Change a scheduled report, or switch it on or off",
    dependencies=_MANAGE,
    responses=_NOT_FOUND,
)
async def update_schedule(
    schedule_id: UUID, payload: ReportScheduleUpdate, service: ReportScheduleServiceDep
) -> ReportScheduleRead:
    return await service.update(schedule_id, payload)


@router.delete(
    "/report-schedules/{schedule_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    response_class=Response,
    summary="Delete a scheduled report with its runs and files",
    dependencies=_MANAGE,
    responses=_NOT_FOUND,
)
async def delete_schedule(schedule_id: UUID, service: ReportScheduleServiceDep) -> None:
    await service.delete(schedule_id)


@router.get(
    "/report-runs",
    response_model=Page[ReportRunRead],
    summary="List produced, pending and failed reports, newest first",
    dependencies=_READ,
)
async def list_runs(
    service: ReportScheduleServiceDep,
    schedule_id: Annotated[UUID | None, Query(description="Only this schedule.")] = None,
    run_status: Annotated[ReportRunStatus | None, Query(alias="status")] = None,
    page: PageNumber = 1,
    page_size: PageSize = 20,
) -> Page[ReportRunRead]:
    return await service.runs(
        schedule_id=schedule_id, status=run_status, page=page, page_size=page_size
    )


@router.get(
    "/report-runs/{run_id}/download",
    response_class=CsvResponse,
    summary="Download a produced report as CSV",
    description="The file as it was produced; later corrections of the data do not change it. "
    "It is deleted after `REPORT_RETENTION_DAYS`. Downloads are recorded in the audit log.",
    dependencies=_READ,
    responses={
        **_NOT_FOUND,
        409: {"model": ErrorResponse, "description": "Not produced yet, or failed."},
    },
)
async def download_run(run_id: UUID, service: ReportScheduleServiceDep) -> CsvResponse:
    filename, content = await service.download(run_id)
    return csv_download(filename, content)
