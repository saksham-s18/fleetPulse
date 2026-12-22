"""Read-only access to durable audit events for fleet administrators."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query

from app.api.dependencies import AuditServiceDep
from app.api.pagination import PageNumber
from app.api.security import require_permission
from app.schemas.audit import AuditEventRead
from app.schemas.common import Page
from app.security.permissions import Permission

router = APIRouter(prefix="/audit-events", tags=["audit"])


@router.get(
    "",
    response_model=Page[AuditEventRead],
    summary="List audit events, newest first",
    dependencies=[Depends(require_permission(Permission.AUDIT_READ))],
)
async def list_audit_events(
    service: AuditServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
) -> Page[AuditEventRead]:
    return await service.page(page=page, page_size=page_size)
