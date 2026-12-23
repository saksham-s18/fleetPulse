"""Data-lifecycle (retention) administration endpoints.

Everything here is administrator-only. Reads need ``retention:read``; anything
that touches data volume or queues work (preview counts, run requests,
cancellation) needs ``retention:execute``. Requests only *record intent*: the
standalone ``retention_worker`` executes runs in bounded, fenced batches.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Query, status

from app.api.dependencies import RetentionServiceDep
from app.api.security import platform_scope, require_permission
from app.models.enums import RetentionPolicyName, RetentionRunStatus
from app.schemas.dlq import CursorPage
from app.schemas.errors import ErrorResponse
from app.schemas.retention import (
    RetentionPreviewRead,
    RetentionRunCreate,
    RetentionRunQuery,
    RetentionRunRead,
    RetentionRunSummary,
    RetentionStatusRead,
)
from app.security.permissions import Permission

router = APIRouter(prefix="/retention", tags=["retention"], dependencies=[Depends(platform_scope)])

_READ = [Depends(require_permission(Permission.RETENTION_READ))]
_EXECUTE = [Depends(require_permission(Permission.RETENTION_EXECUTE))]

_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "The retention run does not exist."},
}
_CONFLICT: dict[int | str, dict[str, object]] = {
    409: {"model": ErrorResponse, "description": "The requested operation conflicts."},
}


@router.get(
    "/status",
    response_model=RetentionStatusRead,
    summary="Configured policies, the active run and the last successful runs",
    dependencies=_READ,
)
async def retention_status(service: RetentionServiceDep) -> RetentionStatusRead:
    return await service.status()


@router.get(
    "/preview",
    response_model=RetentionPreviewRead,
    summary="Dry-run preview: how many rows each policy would remove now",
    dependencies=_EXECUTE,
    description=(
        "Read-only and bounded: each count stops at the preview cap (``capped`` "
        "is then true). Protected rows (active replays, the latest position per "
        "vehicle, open alerts) are excluded exactly as a real run excludes them. "
        "The request is audited."
    ),
)
async def retention_preview(
    service: RetentionServiceDep,
    policy: Annotated[list[RetentionPolicyName] | None, Query()] = None,
) -> RetentionPreviewRead:
    return await service.preview(policy)


@router.post(
    "/runs",
    response_model=RetentionRunRead,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Queue a retention run (dry run by default)",
    dependencies=_EXECUTE,
    responses={
        400: {"model": ErrorResponse, "description": "A selected policy is disabled."},
        **_CONFLICT,
    },
    description=(
        "A dry run walks the same batches and records the same counters without "
        "deleting anything. A real run requires ``dry_run=false``, "
        "``confirm=true`` and ``RETENTION_ENABLED=true``. Only one run can be "
        "queued or running at a time (409 otherwise)."
    ),
)
async def request_retention_run(
    service: RetentionServiceDep,
    data: Annotated[RetentionRunCreate, Body()],
) -> RetentionRunRead:
    return await service.request_run(data)


@router.get(
    "/runs",
    response_model=CursorPage[RetentionRunSummary],
    summary="Execution history, newest first",
    dependencies=_READ,
)
async def list_retention_runs(
    service: RetentionServiceDep,
    run_status: Annotated[RetentionRunStatus | None, Query(alias="status")] = None,
    dry_run: bool | None = None,
    cursor: Annotated[str | None, Query(max_length=512)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> CursorPage[RetentionRunSummary]:
    return await service.list_runs(
        RetentionRunQuery(status=run_status, dry_run=dry_run, cursor=cursor, limit=limit)
    )


@router.get(
    "/runs/{run_id}",
    response_model=RetentionRunRead,
    summary="One run with per-policy progress, counters and failure details",
    dependencies=_READ,
    responses=_NOT_FOUND,
)
async def get_retention_run(run_id: UUID, service: RetentionServiceDep) -> RetentionRunRead:
    return await service.get_run(run_id)


@router.post(
    "/runs/{run_id}/cancel",
    response_model=RetentionRunRead,
    summary="Cancel a queued run, or ask a running one to stop after its batch",
    dependencies=_EXECUTE,
    responses={**_NOT_FOUND, **_CONFLICT},
)
async def cancel_retention_run(run_id: UUID, service: RetentionServiceDep) -> RetentionRunRead:
    return await service.cancel_run(run_id)
