"""Organizations: registration, profile, settings, members and invitations.

The organization in the path is the tenant the request acts in. Naming one the
caller does not belong to answers 404, exactly like one that does not exist.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response, status
from pydantic import AwareDatetime

from app.api.dependencies import (
    AuditServiceDep,
    AuthServiceDep,
    IdempotencyServiceDep,
    InvitationServiceDep,
    OrganizationRegistrationLimiterDep,
    OrganizationServiceDep,
)
from app.api.idempotency import (
    IdempotencyKeyHeader,
    IdempotentReplayUnavailableError,
    idempotency_scope,
)
from app.api.pagination import PageNumber
from app.api.security import (
    CurrentPrincipalDep,
    client_address,
    require_permission,
)
from app.core.exceptions import AuthenticationError, RateLimitedError
from app.models.enums import InvitationStatus, MembershipStatus
from app.repositories.audit import AuditFilters
from app.schemas.audit import AuditEventRead
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.schemas.organization import (
    InvitationCreate,
    InvitationIssued,
    InvitationRead,
    InvitationResend,
    MemberRead,
    MemberRoleUpdate,
    MyOrganization,
    OrganizationRead,
    OrganizationRegister,
    OrganizationSession,
    OrganizationSettings,
    OrganizationSettingsUpdate,
    OrganizationUpdate,
    OwnershipTransfer,
    ReasonBody,
    RoleRead,
)
from app.security.permissions import (
    ORGANIZATION_ROLE_PERMISSIONS,
    OrganizationRole,
    Permission,
    can_manage_role,
)
from app.security.principal import Principal
from app.services.idempotency import Replay, request_fingerprint

router = APIRouter(tags=["organizations"])

PageSize = Annotated[int, Query(ge=1, le=100)]
Search = Annotated[str | None, Query(min_length=1, max_length=100)]

_READ = [Depends(require_permission(Permission.ORGANIZATION_READ))]
_UPDATE = [Depends(require_permission(Permission.ORGANIZATION_UPDATE))]
_MEMBERS = [Depends(require_permission(Permission.MEMBER_READ))]
OwnerPrincipal = Annotated[Principal, Depends(require_permission(Permission.ORGANIZATION_OWN))]
ManagerPrincipal = Annotated[Principal, Depends(require_permission(Permission.MEMBER_MANAGE))]

_ERRORS: dict[int | str, dict[str, object]] = {
    403: {"model": ErrorResponse, "description": "The caller's role does not allow this."},
    404: {
        "model": ErrorResponse,
        "description": "Not found, or not an organization the caller belongs to.",
    },
}
_CHANGE_ERRORS: dict[int | str, dict[str, object]] = {
    **_ERRORS,
    409: {
        "model": ErrorResponse,
        "description": "Conflicts with the current state, for example the last active owner.",
    },
}


def _no_store(response: Response) -> None:
    response.headers["Cache-Control"] = "no-store"


@router.post(
    "/organizations/register",
    response_model=OrganizationSession,
    status_code=status.HTTP_201_CREATED,
    summary="Register an organization and its owner account",
    description="Available only with `ORGANIZATION_SELF_REGISTRATION_ENABLED=true`. The "
    "organization, the account, its owner membership and the first session are created "
    "together or not at all.",
    responses={
        403: {"model": ErrorResponse, "description": "Self-registration is disabled."},
        409: {"model": ErrorResponse, "description": "The email or slug is already used."},
        429: {"model": ErrorResponse, "description": "Too many registrations; retry later."},
    },
)
async def register_organization(
    payload: OrganizationRegister,
    request: Request,
    response: Response,
    service: OrganizationServiceDep,
    auth: AuthServiceDep,
    limiter: OrganizationRegistrationLimiterDep,
) -> OrganizationSession:
    key = f"addr:{client_address(request)}"
    retry_after = await limiter.retry_after(key)
    if retry_after is not None:
        raise RateLimitedError("Too many registrations. Try again later.", retry_after=retry_after)
    # Every attempt counts: each one costs a password hash and may create rows.
    await limiter.record_failure(key)
    _no_store(response)
    return await service.register(payload, auth)


@router.get(
    "/organizations",
    response_model=list[MyOrganization],
    summary="List the organizations the caller belongs to",
)
async def list_my_organizations(
    principal: CurrentPrincipalDep, service: OrganizationServiceDep
) -> list[MyOrganization]:
    if principal.user_id is None:
        raise AuthenticationError("Only user accounts belong to organizations.")
    return await service.list_mine(principal.user_id)


@router.get(
    "/roles",
    response_model=list[RoleRead],
    summary="The organization roles and their permissions",
)
async def list_roles(_principal: CurrentPrincipalDep) -> list[RoleRead]:
    return [
        RoleRead(
            role=role,
            permissions=sorted(permissions, key=str),
            manages=[target for target in OrganizationRole if can_manage_role(role, target)],
        )
        for role, permissions in ORGANIZATION_ROLE_PERMISSIONS.items()
    ]


@router.get(
    "/organizations/{organization_id}",
    response_model=OrganizationRead,
    summary="Get an organization's profile",
    dependencies=_READ,
    responses=_ERRORS,
)
async def get_organization(
    organization_id: UUID, service: OrganizationServiceDep
) -> OrganizationRead:
    return await service.get(organization_id)


@router.patch(
    "/organizations/{organization_id}",
    response_model=OrganizationRead,
    summary="Change an organization's profile",
    dependencies=_UPDATE,
    responses=_ERRORS,
)
async def update_organization(
    organization_id: UUID, payload: OrganizationUpdate, service: OrganizationServiceDep
) -> OrganizationRead:
    return await service.update(organization_id, payload)


@router.get(
    "/organizations/{organization_id}/settings",
    response_model=OrganizationSettings,
    summary="Get an organization's settings (defaults included)",
    dependencies=_READ,
    responses=_ERRORS,
)
async def get_organization_settings(
    organization_id: UUID, service: OrganizationServiceDep
) -> OrganizationSettings:
    return await service.get_settings(organization_id)


@router.patch(
    "/organizations/{organization_id}/settings",
    response_model=OrganizationSettings,
    summary="Change some settings; null restores a default",
    dependencies=_UPDATE,
    responses=_ERRORS,
)
async def update_organization_settings(
    organization_id: UUID, payload: OrganizationSettingsUpdate, service: OrganizationServiceDep
) -> OrganizationSettings:
    return await service.update_settings(organization_id, payload)


@router.post(
    "/organizations/{organization_id}/close",
    response_model=OrganizationRead,
    summary="Close the organization (owners only)",
    description="Ends all access, including devices, and revokes pending invitations. Data is "
    "kept; only the platform operator can reactivate the organization.",
    responses=_CHANGE_ERRORS,
)
async def close_organization(
    organization_id: UUID,
    payload: ReasonBody,
    principal: OwnerPrincipal,
    service: OrganizationServiceDep,
) -> OrganizationRead:
    return await service.close(organization_id, principal, payload.reason)


@router.post(
    "/organizations/{organization_id}/leave",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Give up your own membership",
    responses=_CHANGE_ERRORS,
)
async def leave_organization(
    organization_id: UUID,
    principal: Annotated[Principal, Depends(require_permission(Permission.ORGANIZATION_READ))],
    service: OrganizationServiceDep,
) -> None:
    await service.leave(organization_id, principal)


@router.post(
    "/organizations/{organization_id}/ownership-transfer",
    response_model=MemberRead,
    summary="Make another member owner and become an admin",
    responses=_CHANGE_ERRORS,
)
async def transfer_ownership(
    organization_id: UUID,
    payload: OwnershipTransfer,
    principal: OwnerPrincipal,
    service: OrganizationServiceDep,
) -> MemberRead:
    return await service.transfer_ownership(organization_id, payload.membership_id, principal)


# -- members -------------------------------------------------------------------


@router.get(
    "/organizations/{organization_id}/members",
    response_model=Page[MemberRead],
    summary="List members, newest first",
    dependencies=_MEMBERS,
    responses=_ERRORS,
)
async def list_members(
    organization_id: UUID,
    service: OrganizationServiceDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
    role: OrganizationRole | None = None,
    membership_status: Annotated[MembershipStatus | None, Query(alias="status")] = None,
    q: Annotated[Search, Query(description="Part of the email address.")] = None,
) -> Page[MemberRead]:
    return await service.list_members(
        organization_id,
        page=page,
        page_size=page_size,
        role=role,
        status=membership_status,
        query=q,
    )


@router.get(
    "/organizations/{organization_id}/members/{membership_id}",
    response_model=MemberRead,
    summary="Get a member",
    dependencies=_MEMBERS,
    responses=_ERRORS,
)
async def get_member(
    organization_id: UUID, membership_id: UUID, service: OrganizationServiceDep
) -> MemberRead:
    return await service.get_member(organization_id, membership_id)


@router.patch(
    "/organizations/{organization_id}/members/{membership_id}",
    response_model=MemberRead,
    summary="Change a member's role",
    description="Owners manage every role; admins manage fleet managers, dispatchers and "
    "analysts. The change applies to the member's next request.",
    responses=_CHANGE_ERRORS,
)
async def change_member_role(
    organization_id: UUID,
    membership_id: UUID,
    payload: MemberRoleUpdate,
    principal: ManagerPrincipal,
    service: OrganizationServiceDep,
) -> MemberRead:
    return await service.change_role(organization_id, membership_id, payload.role, principal)


@router.post(
    "/organizations/{organization_id}/members/{membership_id}/deactivate",
    response_model=MemberRead,
    summary="Suspend a member's access to this organization",
    responses=_CHANGE_ERRORS,
)
async def deactivate_member(
    organization_id: UUID,
    membership_id: UUID,
    principal: ManagerPrincipal,
    service: OrganizationServiceDep,
) -> MemberRead:
    return await service.deactivate_member(organization_id, membership_id, principal)


@router.post(
    "/organizations/{organization_id}/members/{membership_id}/activate",
    response_model=MemberRead,
    summary="Restore a deactivated member's access",
    responses=_CHANGE_ERRORS,
)
async def activate_member(
    organization_id: UUID,
    membership_id: UUID,
    principal: ManagerPrincipal,
    service: OrganizationServiceDep,
) -> MemberRead:
    return await service.activate_member(organization_id, membership_id, principal)


@router.delete(
    "/organizations/{organization_id}/members/{membership_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Remove a member",
    description="Deletes the membership, not the account. The audit history is kept.",
    responses=_CHANGE_ERRORS,
)
async def remove_member(
    organization_id: UUID,
    membership_id: UUID,
    principal: ManagerPrincipal,
    service: OrganizationServiceDep,
) -> None:
    await service.remove_member(organization_id, membership_id, principal)


# -- invitations ------------------------------------------------------------------


@router.post(
    "/organizations/{organization_id}/invitations",
    response_model=InvitationIssued,
    status_code=status.HTTP_201_CREATED,
    summary="Invite someone by email address",
    description="The response contains the invitation token **once**; deliver it to the "
    "invitee yourself, or set `send_email` to have FleetPulse e-mail an invitation as well.",
    responses=_CHANGE_ERRORS,
)
async def create_invitation(
    organization_id: UUID,
    payload: InvitationCreate,
    request: Request,
    response: Response,
    principal: ManagerPrincipal,
    service: InvitationServiceDep,
    idempotency: IdempotencyServiceDep,
    idempotency_key: IdempotencyKeyHeader = None,
) -> InvitationIssued:
    invitation_id: UUID | None = None
    if idempotency_key is not None:
        outcome = await idempotency.begin(
            scope=idempotency_scope("invitation.create"),
            key=idempotency_key,
            request_hash=request_fingerprint(
                request.method,
                request.url.path,
                # Without defaults: a new optional field must not make a retry
                # that spans an upgrade look like a different request.
                payload.model_dump(mode="json", exclude_defaults=True),
            ),
            resource_type="invitation",
            status_code=status.HTTP_201_CREATED,
            operation="invitation_create",
        )
        if isinstance(outcome, Replay):
            raise IdempotentReplayUnavailableError(
                f"This request already created invitation {outcome.resource_id}. Its token was "
                "returned once and is not stored; resend the invitation to get a new one."
            )
        invitation_id = outcome.resource_id
    _no_store(response)
    return await service.create(
        organization_id,
        payload.email,
        payload.role,
        principal,
        invitation_id=invitation_id,
        send_email=payload.send_email,
    )


@router.get(
    "/organizations/{organization_id}/invitations",
    response_model=Page[InvitationRead],
    summary="List invitations, newest first",
    dependencies=_MEMBERS,
    responses=_ERRORS,
)
async def list_invitations(
    organization_id: UUID,
    service: InvitationServiceDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
    invitation_status: Annotated[InvitationStatus | None, Query(alias="status")] = None,
) -> Page[InvitationRead]:
    return await service.list(
        organization_id, page=page, page_size=page_size, status=invitation_status
    )


@router.post(
    "/organizations/{organization_id}/invitations/{invitation_id}/revoke",
    response_model=InvitationRead,
    summary="Revoke a pending invitation",
    responses=_CHANGE_ERRORS,
)
async def revoke_invitation(
    organization_id: UUID,
    invitation_id: UUID,
    principal: ManagerPrincipal,
    service: InvitationServiceDep,
) -> InvitationRead:
    return await service.revoke(organization_id, invitation_id, principal)


@router.post(
    "/organizations/{organization_id}/invitations/{invitation_id}/resend",
    response_model=InvitationIssued,
    summary="Issue a new token for a pending invitation",
    description="The previous tokens (also an e-mailed one) stop working and the lifetime "
    "starts again.",
    responses=_CHANGE_ERRORS,
)
async def resend_invitation(
    organization_id: UUID,
    invitation_id: UUID,
    response: Response,
    principal: ManagerPrincipal,
    service: InvitationServiceDep,
    payload: InvitationResend | None = None,
) -> InvitationIssued:
    _no_store(response)
    return await service.resend(
        organization_id,
        invitation_id,
        principal,
        send_email=payload is not None and payload.send_email,
    )


# -- audit ---------------------------------------------------------------------------


@router.get(
    "/organizations/{organization_id}/audit-events",
    response_model=Page[AuditEventRead],
    summary="The organization's audit history, newest first",
    dependencies=[Depends(require_permission(Permission.AUDIT_READ))],
    responses=_ERRORS,
)
async def list_organization_audit_events(
    organization_id: UUID,
    service: AuditServiceDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
    action: Annotated[str | None, Query(max_length=100)] = None,
    resource_type: Annotated[str | None, Query(max_length=100)] = None,
    resource_id: Annotated[str | None, Query(max_length=200)] = None,
    actor_user_id: UUID | None = None,
    outcome: Annotated[str | None, Query(max_length=20)] = None,
    occurred_from: Annotated[AwareDatetime | None, Query(alias="from")] = None,
    occurred_to: Annotated[AwareDatetime | None, Query(alias="to")] = None,
) -> Page[AuditEventRead]:
    return await service.page(
        page=page,
        page_size=page_size,
        organization_id=organization_id,
        filters=AuditFilters(
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            actor_user_id=actor_user_id,
            outcome=outcome,
            occurred_from=occurred_from,
            occurred_to=occurred_to,
        ),
    )
