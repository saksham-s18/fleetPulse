"""Read-only access to durable audit events of the caller's organization."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query

from app.api.dependencies import AuditServiceDep
from app.api.pagination import PageNumber
from app.api.security import require_permission
from app.schemas.audit import AuditEventRead
from app.schemas.common import Page
from app.security.permissions import Permission
from app.security.principal import Principal
from app.security.tenancy import DEFAULT_ORGANIZATION_ID

router = APIRouter(prefix="/audit-events", tags=["audit"])


@router.get(
    "",
    response_model=Page[AuditEventRead],
    summary="List audit events, newest first",
    description="The events of the organization the caller acts in. In the default "
    "organization a platform administrator also sees events that belong to no organization "
    "(logins, replay, retention and everything recorded before organizations existed).",
)
async def list_audit_events(
    principal: Annotated[Principal, Depends(require_permission(Permission.AUDIT_READ))],
    service: AuditServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
) -> Page[AuditEventRead]:
    organization_id = principal.organization_id or DEFAULT_ORGANIZATION_ID
    return await service.page(
        page=page,
        page_size=page_size,
        organization_id=organization_id,
        include_platform_events=(
            principal.is_platform and organization_id == DEFAULT_ORGANIZATION_ID
        ),
    )
