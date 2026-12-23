"""Replay job endpoints: create, inspect, list and cancel durable replay jobs.

Jobs are executed by ``python -m app.workers.replay_worker``; these endpoints
only record intent and report persisted progress, so they never block on Redis
or on the replay itself.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status

from app.api.dependencies import ReplayJobServiceDep
from app.api.pagination import PageNumber
from app.api.security import platform_scope, require_permission
from app.models.enums import ReplayJobKind, ReplayJobStatus
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.schemas.replay_job import ReplayJobCreate, ReplayJobRead
from app.security.permissions import Permission

router = APIRouter(
    prefix="/replay-jobs", tags=["replay-jobs"], dependencies=[Depends(platform_scope)]
)

_READ = [Depends(require_permission(Permission.REPLAY_READ))]
_WRITE = [Depends(require_permission(Permission.REPLAY_WRITE))]

_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "The replay job does not exist."},
}


@router.post(
    "",
    response_model=ReplayJobRead,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Queue a replay or projection rebuild",
    dependencies=_WRITE,
    description=(
        "Queues a durable job and returns immediately. `kind=incremental` re-applies the "
        "selected PostgreSQL telemetry to the active Redis projection; `kind=rebuild` builds "
        "a complete replacement in a shadow namespace and activates it atomically."
    ),
    responses={
        404: {"model": ErrorResponse, "description": "The vehicle or shipment does not exist."},
        409: {
            "model": ErrorResponse,
            "description": "An identical job is already queued or running.",
        },
        422: {"model": ErrorResponse, "description": "The request failed validation."},
    },
)
async def create_replay_job(
    payload: ReplayJobCreate,
    service: ReplayJobServiceDep,
) -> ReplayJobRead:
    return await service.create(payload)


@router.get(
    "",
    response_model=Page[ReplayJobRead],
    summary="List replay jobs, newest first",
    dependencies=_READ,
)
async def list_replay_jobs(
    service: ReplayJobServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    status_filter: Annotated[ReplayJobStatus | None, Query(alias="status")] = None,
    kind: ReplayJobKind | None = None,
) -> Page[ReplayJobRead]:
    return await service.list(page=page, page_size=page_size, status=status_filter, kind=kind)


@router.get(
    "/{job_id}",
    response_model=ReplayJobRead,
    summary="Get a replay job with its persisted progress",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def get_replay_job(job_id: UUID, service: ReplayJobServiceDep) -> ReplayJobRead:
    return await service.get(job_id)


@router.post(
    "/{job_id}/cancel",
    response_model=ReplayJobRead,
    summary="Cancel a replay job",
    dependencies=_WRITE,
    description=(
        "A queued job is cancelled immediately. A running job is asked to stop and ends as "
        "`cancelled` at its next checkpoint. A rebuild that already activated its projection "
        "cannot be undone and completes instead."
    ),
    responses={
        **_NOT_FOUND,
        409: {"model": ErrorResponse, "description": "The job already finished."},
    },
)
async def cancel_replay_job(job_id: UUID, service: ReplayJobServiceDep) -> ReplayJobRead:
    return await service.cancel(job_id)
