"""Organization registration, profile, settings, lifecycle and members.

Concurrency: every change to who may do what in an organization (roles,
activation, removal, ownership, lifecycle, accepting an invitation) locks the
organization row first and then re-reads the actor's own membership, so a
request is judged by the state after all earlier changes and two owners cannot
remove each other. Lock order: organization, then user, then membership.
"""

import re
import secrets
from datetime import UTC, datetime
from uuid import UUID, uuid4

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import (
    AuthorizationError,
    BadRequestError,
    ConflictError,
    InvalidQueryError,
    NotFoundError,
)
from app.models.enums import MembershipStatus, OrganizationStatus
from app.models.organization import Organization, OrganizationMembership
from app.models.user import User
from app.repositories.organization import (
    InvitationRepository,
    MembershipRepository,
    OrganizationRepository,
)
from app.schemas.common import Page
from app.schemas.organization import (
    MemberRead,
    MyOrganization,
    OrganizationPlatformRead,
    OrganizationProfile,
    OrganizationRead,
    OrganizationRegister,
    OrganizationSession,
    OrganizationSettings,
    OrganizationSettingsUpdate,
    OrganizationUpdate,
)
from app.security.permissions import OrganizationRole, can_manage_role
from app.security.principal import Principal
from app.security.tenancy import DEFAULT_ORGANIZATION_ID
from app.services.audit import AuditAction, AuditService
from app.services.auth import AuthService
from app.services.pagination import build_page
from app.services.tenant_resolution import ORGANIZATION_NOT_FOUND
from app.services.transactions import commit_session, flush_session

MEMBER_NOT_FOUND = "Member not found."
LAST_OWNER = "An organization needs at least one active owner. Transfer ownership first."


def _now() -> datetime:
    return datetime.now(UTC)


def _slug_base(name: str) -> str:
    base = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")[:40].strip("-")
    return base or "organization"


async def new_organization(session: AsyncSession, profile: OrganizationProfile) -> Organization:
    """Add an organization to the session (no flush)."""
    slug = profile.slug
    if slug is None:
        # Random suffix: equal names never collide, and a slug reveals nothing
        # about whether another organization has the same name.
        slug = f"{_slug_base(profile.name)}-{secrets.token_hex(4)}"
    elif await OrganizationRepository(session).slug_exists(slug):
        raise ConflictError("An organization with this slug already exists.")
    organization = Organization(
        id=uuid4(),
        name=profile.name,
        slug=slug,
        contact_email=profile.contact_email,
        contact_phone=profile.contact_phone,
        country=profile.country,
    )
    OrganizationRepository(session).add(organization)
    return organization


def settings_of(organization: Organization) -> OrganizationSettings:
    return OrganizationSettings.model_validate(organization.settings or {})


async def organization_settings(
    session: AsyncSession, organization_id: UUID
) -> OrganizationSettings:
    organization = await OrganizationRepository(session).get(organization_id)
    if organization is None:
        raise NotFoundError(ORGANIZATION_NOT_FOUND)
    return settings_of(organization)


class OrganizationService:
    def __init__(self, session: AsyncSession, settings: Settings) -> None:
        self._session = session
        self._settings = settings
        self._organizations = OrganizationRepository(session)
        self._members = MembershipRepository(session)
        self._invitations = InvitationRepository(session)
        self._audit = AuditService(session)

    # -- registration --------------------------------------------------------

    async def register(self, data: OrganizationRegister, auth: AuthService) -> OrganizationSession:
        """Create the organization, its owner account and a session, atomically."""
        if not self._settings.organization_self_registration_enabled:
            raise AuthorizationError("Organization self-registration is disabled.")
        organization = await new_organization(self._session, data.organization)
        user = await auth.new_account(data.email, data.password)
        membership = OrganizationMembership(
            id=uuid4(),
            organization_id=organization.id,
            user_id=user.id,
            role=OrganizationRole.OWNER,
        )
        # Parents before children: these models have no ORM relationships.
        await flush_session(self._session)
        self._members.add(membership)
        tokens = auth.issue_session(user)
        self._audit.record(
            AuditAction.ORGANIZATION_REGISTER,
            resource_type="organization",
            resource_id=organization.id,
            details={"name": organization.name, "slug": organization.slug},
            actor_user_id=user.id,
            actor_label=f"user:{user.id}",
            organization_id=organization.id,
        )
        await commit_session(self._session)
        await self._session.refresh(organization)
        return OrganizationSession(
            organization=OrganizationRead.model_validate(organization),
            membership_id=membership.id,
            role=membership.role,
            tokens=tokens,
        )

    # -- profile and settings ------------------------------------------------

    async def list_mine(self, user_id: UUID) -> list[MyOrganization]:
        return [
            MyOrganization.build(membership, organization)
            for membership, organization in await self._members.list_organizations(user_id)
            if membership.status is MembershipStatus.ACTIVE
        ]

    async def get(self, organization_id: UUID) -> OrganizationRead:
        return OrganizationRead.model_validate(await self._get(organization_id))

    async def update(self, organization_id: UUID, data: OrganizationUpdate) -> OrganizationRead:
        changes = data.model_dump(exclude_unset=True)
        if not changes:
            raise BadRequestError("No fields were provided for update.")
        if changes.get("name", "") is None:
            raise BadRequestError("'name' cannot be null.")
        organization = await self._lock(organization_id)
        for field, value in changes.items():
            setattr(organization, field, value)
        self._audit.record(
            AuditAction.ORGANIZATION_UPDATE,
            resource_type="organization",
            resource_id=organization_id,
            details={"fields": sorted(changes)},
            organization_id=organization_id,
        )
        return await self._saved(organization)

    async def get_settings(self, organization_id: UUID) -> OrganizationSettings:
        return settings_of(await self._get(organization_id))

    async def update_settings(
        self, organization_id: UUID, data: OrganizationSettingsUpdate
    ) -> OrganizationSettings:
        changes = data.model_dump(exclude_unset=True)
        if not changes:
            raise BadRequestError("No fields were provided for update.")
        organization = await self._lock(organization_id)
        # ``null`` returns a setting to its default.
        merged = {**(organization.settings or {}), **changes}
        merged = {key: value for key, value in merged.items() if value is not None}
        try:
            settings = OrganizationSettings.model_validate(merged)
        except ValidationError as exc:
            raise InvalidQueryError(
                "The settings are invalid.",
                details=[
                    {
                        "location": ["body", *error["loc"]],
                        "message": error["msg"],
                        "type": error["type"],
                    }
                    for error in exc.errors()
                ],
            ) from exc
        organization.settings = merged
        self._audit.record(
            AuditAction.ORGANIZATION_SETTINGS,
            resource_type="organization",
            resource_id=organization_id,
            details={"changes": changes},
            organization_id=organization_id,
        )
        await commit_session(self._session)
        return settings

    # -- lifecycle -----------------------------------------------------------

    async def close(
        self, organization_id: UUID, principal: Principal, reason: str | None
    ) -> OrganizationRead:
        """Owner-initiated end: access stops at once, data is kept."""
        organization = await self._lock(organization_id)
        if await self._actor_role(organization_id, principal) is not OrganizationRole.OWNER:
            raise AuthorizationError("Only an owner may close the organization.")
        return await self._change_status(
            organization, OrganizationStatus.CLOSED, AuditAction.ORGANIZATION_CLOSE, reason
        )

    async def suspend(self, organization_id: UUID, reason: str) -> OrganizationRead:
        return await self._change_status(
            await self._lock(organization_id),
            OrganizationStatus.SUSPENDED,
            AuditAction.ORGANIZATION_SUSPEND,
            reason,
        )

    async def reactivate(self, organization_id: UUID) -> OrganizationRead:
        return await self._change_status(
            await self._lock(organization_id),
            OrganizationStatus.ACTIVE,
            AuditAction.ORGANIZATION_REACTIVATE,
            None,
        )

    async def _change_status(
        self,
        organization: Organization,
        status: OrganizationStatus,
        action: str,
        reason: str | None,
    ) -> OrganizationRead:
        if organization.id == DEFAULT_ORGANIZATION_ID and status is not OrganizationStatus.ACTIVE:
            raise ConflictError("The default organization cannot be suspended or closed.")
        if organization.status is status:
            raise ConflictError(f"The organization is already {status.value}.")
        previous = organization.status
        organization.status = status
        organization.status_reason = reason
        organization.status_changed_at = _now()
        if status is OrganizationStatus.CLOSED:
            await self._invitations.revoke_pending(organization.id, _now())
        self._audit.record(
            action,
            resource_type="organization",
            resource_id=organization.id,
            details={"from": previous.value, "to": status.value, "reason": reason},
            organization_id=organization.id,
        )
        return await self._saved(organization)

    # -- platform administration ----------------------------------------------

    async def list_all(
        self, *, page: int, page_size: int, status: OrganizationStatus | None, query: str | None
    ) -> Page[OrganizationRead]:
        rows, total = await self._organizations.list_page(
            status=status, query=query, offset=(page - 1) * page_size, limit=page_size
        )
        return build_page(
            [OrganizationRead.model_validate(row) for row in rows], total, page, page_size
        )

    async def get_for_platform(self, organization_id: UUID) -> OrganizationPlatformRead:
        organization = await self._get(organization_id)
        return OrganizationPlatformRead(
            **OrganizationRead.model_validate(organization).model_dump(),
            member_count=await self._members.count_members(organization_id),
        )

    # -- members ---------------------------------------------------------------

    async def list_members(
        self,
        organization_id: UUID,
        *,
        page: int,
        page_size: int,
        role: OrganizationRole | None,
        status: MembershipStatus | None,
        query: str | None,
    ) -> Page[MemberRead]:
        rows, total = await self._members.list_page(
            organization_id,
            role=role,
            status=status,
            query=query,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return build_page([MemberRead.build(*row) for row in rows], total, page, page_size)

    async def get_member(self, organization_id: UUID, membership_id: UUID) -> MemberRead:
        found = await self._members.get(organization_id, membership_id)
        if found is None:
            raise NotFoundError(MEMBER_NOT_FOUND)
        return MemberRead.build(*found)

    async def change_role(
        self,
        organization_id: UUID,
        membership_id: UUID,
        role: OrganizationRole,
        principal: Principal,
    ) -> MemberRead:
        actor, membership, user = await self._manage(organization_id, membership_id, principal)
        if not can_manage_role(actor, role):
            raise AuthorizationError(f"Your role may not grant the role {role.value}.")
        if membership.role is role:
            return MemberRead.build(membership, user)
        if membership.role is OrganizationRole.OWNER:
            await self._keep_an_owner(membership)
        previous = membership.role
        membership.role = role
        if role not in {OrganizationRole.OWNER, OrganizationRole.ADMIN}:
            await self._void_invitations_of(membership)
        self._record_member(
            AuditAction.MEMBER_ROLE, membership, {"from": previous.value, "to": role.value}
        )
        return await self._saved_member(membership, user)

    async def deactivate_member(
        self, organization_id: UUID, membership_id: UUID, principal: Principal
    ) -> MemberRead:
        _, membership, user = await self._manage(organization_id, membership_id, principal)
        if membership.status is MembershipStatus.DEACTIVATED:
            raise ConflictError("This member is already deactivated.")
        await self._keep_an_owner(membership)
        membership.status = MembershipStatus.DEACTIVATED
        membership.deactivated_at = _now()
        await self._void_invitations_of(membership)
        self._record_member(AuditAction.MEMBER_DEACTIVATE, membership)
        return await self._saved_member(membership, user)

    async def activate_member(
        self, organization_id: UUID, membership_id: UUID, principal: Principal
    ) -> MemberRead:
        _, membership, user = await self._manage(organization_id, membership_id, principal)
        if membership.status is MembershipStatus.ACTIVE:
            raise ConflictError("This member is already active.")
        membership.status = MembershipStatus.ACTIVE
        membership.deactivated_at = None
        self._record_member(AuditAction.MEMBER_ACTIVATE, membership)
        return await self._saved_member(membership, user)

    async def remove_member(
        self, organization_id: UUID, membership_id: UUID, principal: Principal
    ) -> None:
        _, membership, _user = await self._manage(organization_id, membership_id, principal)
        await self._remove(membership, AuditAction.MEMBER_REMOVE)

    async def leave(self, organization_id: UUID, principal: Principal) -> None:
        await self._lock(organization_id)
        membership = (
            await self._members.for_user(organization_id, principal.user_id)
            if principal.user_id is not None
            else None
        )
        if membership is None:
            raise ConflictError("You have no membership in this organization to give up.")
        await self._remove(membership, AuditAction.MEMBER_LEAVE)

    async def transfer_ownership(
        self, organization_id: UUID, membership_id: UUID, principal: Principal
    ) -> MemberRead:
        """Make another active member owner and step down to admin, in one step."""
        await self._lock(organization_id)
        if await self._actor_role(organization_id, principal) is not OrganizationRole.OWNER:
            raise AuthorizationError("Only an owner may transfer ownership.")
        found = await self._members.get(organization_id, membership_id)
        if found is None:
            raise NotFoundError(MEMBER_NOT_FOUND)
        target, user = found
        if target.id == principal.membership_id or target.role is OrganizationRole.OWNER:
            raise ConflictError("This member is already an owner.")
        if target.status is not MembershipStatus.ACTIVE or not user.is_active:
            raise ConflictError("Ownership can only be transferred to an active member.")
        target.role = OrganizationRole.OWNER
        if principal.membership_id is not None:
            own = await self._members.get(organization_id, principal.membership_id)
            if own is not None:
                own[0].role = OrganizationRole.ADMIN
        self._record_member(AuditAction.OWNERSHIP_TRANSFER, target)
        return await self._saved_member(target, user)

    # -- helpers ---------------------------------------------------------------

    async def _get(self, organization_id: UUID) -> Organization:
        organization = await self._organizations.get(organization_id)
        if organization is None:
            raise NotFoundError(ORGANIZATION_NOT_FOUND)
        return organization

    async def _lock(self, organization_id: UUID) -> Organization:
        organization = await self._organizations.lock(organization_id)
        if organization is None:
            raise NotFoundError(ORGANIZATION_NOT_FOUND)
        return organization

    async def _actor_role(self, organization_id: UUID, principal: Principal) -> OrganizationRole:
        return await current_role(self._members, organization_id, principal)

    async def _manage(
        self, organization_id: UUID, membership_id: UUID, principal: Principal
    ) -> tuple[OrganizationRole, OrganizationMembership, User]:
        """Lock, then check that the actor may manage the target as it is now."""
        await self._lock(organization_id)
        actor = await self._actor_role(organization_id, principal)
        found = await self._members.get(organization_id, membership_id)
        if found is None:
            raise NotFoundError(MEMBER_NOT_FOUND)
        membership, user = found
        if not can_manage_role(actor, membership.role):
            raise AuthorizationError(
                f"Your role may not manage a member with the role {membership.role.value}."
            )
        return actor, membership, user

    async def _keep_an_owner(self, membership: OrganizationMembership) -> None:
        if (
            membership.role is OrganizationRole.OWNER
            and membership.status is MembershipStatus.ACTIVE
            and not await self._members.has_other_owner(membership.organization_id, membership.id)
        ):
            raise ConflictError(LAST_OWNER)

    async def _remove(self, membership: OrganizationMembership, action: str) -> None:
        await self._keep_an_owner(membership)
        await self._void_invitations_of(membership)
        self._record_member(action, membership, {"role": membership.role.value})
        await self._members.delete(membership)
        await commit_session(self._session)

    async def _void_invitations_of(self, membership: OrganizationMembership) -> None:
        """Whoever may no longer invite must not leave usable invitations behind."""
        await self._invitations.revoke_pending(
            membership.organization_id, _now(), invited_by=membership.user_id
        )

    def _record_member(
        self,
        action: str,
        membership: OrganizationMembership,
        details: dict[str, str] | None = None,
    ) -> None:
        self._audit.record(
            action,
            resource_type="membership",
            resource_id=membership.id,
            details={"user_id": str(membership.user_id), **(details or {})},
            organization_id=membership.organization_id,
        )

    async def _saved(self, organization: Organization) -> OrganizationRead:
        await commit_session(self._session)
        await self._session.refresh(organization)
        return OrganizationRead.model_validate(organization)

    async def _saved_member(self, membership: OrganizationMembership, user: User) -> MemberRead:
        await commit_session(self._session)
        return MemberRead.build(membership, user)


async def current_role(
    members: MembershipRepository, organization_id: UUID, principal: Principal
) -> OrganizationRole:
    """The actor's role now, re-read under the organization lock.

    Access without a membership (platform administrator in the default
    organization, development mode) was granted by the principal itself.
    """
    if principal.membership_id is not None and principal.user_id is not None:
        membership = await members.for_user(organization_id, principal.user_id)
        if membership is not None and membership.status is MembershipStatus.ACTIVE:
            if principal.organization_role is OrganizationRole.OWNER and principal.roles:
                return OrganizationRole.OWNER
            return membership.role
    elif principal.organization_role is not None:
        return principal.organization_role
    raise AuthorizationError("You are no longer an active member of this organization.")
