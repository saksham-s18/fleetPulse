"""Platform administration of organizations.

For whoever operates this deployment (``fleet_admin``). It manages the
organizations themselves and gives no access to their fleets or members.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response, status

from app.api.dependencies import InvitationServiceDep, OrganizationServiceDep
from app.api.pagination import PageNumber
from app.api.security import platform_scope, require_permission
from app.models.enums import OrganizationStatus
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.schemas.organization import (
    InvitationIssued,
    OrganizationPlatformRead,
    OrganizationRead,
    OwnerInvitationCreate,
    PlatformOrganizationCreate,
    PlatformOrganizationCreated,
    SuspendBody,
)
from app.security.permissions import Permission

# The path parameter is ``org_id``, not ``organization_id``: here the
# organization is the object being administered, not the tenant to act in.
router = APIRouter(
    prefix="/platform/organizations",
    tags=["platform"],
    dependencies=[
        Depends(require_permission(Permission.PLATFORM_ORGANIZATIONS)),
        Depends(platform_scope),
    ],
    responses={
        404: {"model": ErrorResponse, "description": "Organization not found."},
    },
)


@router.post(
    "",
    response_model=PlatformOrganizationCreated,
    status_code=status.HTTP_201_CREATED,
    summary="Create an organization and invite its owner",
    description="The owner invitation's token is returned **once**; deliver it to the owner, or "
    "set `send_email`.",
    responses={409: {"model": ErrorResponse, "description": "The slug is already used."}},
)
async def create_organization(
    payload: PlatformOrganizationCreate, response: Response, service: InvitationServiceDep
) -> PlatformOrganizationCreated:
    response.headers["Cache-Control"] = "no-store"
    return await service.create_organization(payload)


@router.get("", response_model=Page[OrganizationRead], summary="List organizations, newest first")
async def list_organizations(
    service: OrganizationServiceDep,
    page: PageNumber = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    organization_status: Annotated[OrganizationStatus | None, Query(alias="status")] = None,
    q: Annotated[
        str | None, Query(min_length=1, max_length=100, description="Part of the name or slug.")
    ] = None,
) -> Page[OrganizationRead]:
    return await service.list_all(
        page=page, page_size=page_size, status=organization_status, query=q
    )


@router.get("/{org_id}", response_model=OrganizationPlatformRead, summary="Get an organization")
async def get_organization(
    org_id: UUID, service: OrganizationServiceDep
) -> OrganizationPlatformRead:
    return await service.get_for_platform(org_id)


@router.post(
    "/{org_id}/suspend",
    response_model=OrganizationRead,
    summary="Suspend an organization",
    description="Members and devices are refused from their next request on; data is kept.",
    responses={409: {"model": ErrorResponse, "description": "Already suspended, or default."}},
)
async def suspend_organization(
    org_id: UUID, payload: SuspendBody, service: OrganizationServiceDep
) -> OrganizationRead:
    return await service.suspend(org_id, payload.reason)


@router.post(
    "/{org_id}/reactivate",
    response_model=OrganizationRead,
    summary="Reactivate a suspended or closed organization",
    responses={409: {"model": ErrorResponse, "description": "Already active."}},
)
async def reactivate_organization(
    org_id: UUID, service: OrganizationServiceDep
) -> OrganizationRead:
    return await service.reactivate(org_id)


@router.post(
    "/{org_id}/owner-invitation",
    response_model=InvitationIssued,
    status_code=status.HTTP_201_CREATED,
    summary="Issue a new owner invitation",
    description="Revokes pending owner invitations. Use it when the first invitation was lost "
    "or the organization has no usable owner any more.",
    responses={409: {"model": ErrorResponse, "description": "Already a member."}},
)
async def invite_owner(
    org_id: UUID,
    payload: OwnerInvitationCreate,
    response: Response,
    service: InvitationServiceDep,
) -> InvitationIssued:
    response.headers["Cache-Control"] = "no-store"
    return await service.create_owner_invitation(
        org_id, payload.email, send_email=payload.send_email
    )
