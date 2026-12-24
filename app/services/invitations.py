"""Organization invitations: issue, resend, revoke, preview and accept.

The token is returned once to the inviter, who delivers it. With ``send_email``
FleetPulse also mails the invitee a second token: the worker that sends the
message creates it (:mod:`app.services.notifications.delivery`), so no token is
ever stored or queued, only digests are. Both tokens open the same invitation and
end with it. Holding a token is what proves the right to join, so:

- an address that already has an account can only be joined by that signed-in
  account; a token never sets the password of an existing account;
- an unknown, used, revoked and expired token all give the same 404;
- the inviter's right to invite is checked when inviting, and losing it
  revokes the invitations they left pending.
"""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import AuthorizationError, ConflictError, NotFoundError
from app.models.enums import InvitationStatus, MembershipStatus, OrganizationStatus
from app.models.organization import (
    Organization,
    OrganizationInvitation,
    OrganizationMembership,
)
from app.models.user import User
from app.repositories.organization import (
    InvitationRepository,
    MembershipRepository,
    OrganizationRepository,
)
from app.repositories.user import UserRepository
from app.schemas.common import Page
from app.schemas.organization import (
    InvitationIssued,
    InvitationPreview,
    InvitationRead,
    MyOrganization,
    OrganizationRead,
    OrganizationSession,
    PlatformOrganizationCreate,
    PlatformOrganizationCreated,
)
from app.security.context import current_actor_user_id
from app.security.invitation_tokens import hash_invitation_token, new_invitation_token
from app.security.permissions import OrganizationRole, can_manage_role
from app.security.principal import Principal
from app.services.audit import AuditAction, AuditService
from app.services.auth import AuthService
from app.services.notifications.outbox_admin import queue_invitation_email
from app.services.organizations import current_role, new_organization, settings_of
from app.services.pagination import build_page
from app.services.tenant_resolution import ORGANIZATION_NOT_FOUND
from app.services.transactions import commit_session, flush_session

INVITATION_NOT_FOUND = "Invitation not found."


class InvalidInvitationError(NotFoundError):
    """The token does not open any invitation (whatever the reason)."""

    code = "invitation_invalid"

    def __init__(self) -> None:
        super().__init__("This invitation is invalid, has expired or was already used.")


def _now() -> datetime:
    return datetime.now(UTC)


class InvitationService:
    def __init__(self, session: AsyncSession, settings: Settings) -> None:
        self._session = session
        self._settings = settings
        self._organizations = OrganizationRepository(session)
        self._members = MembershipRepository(session)
        self._invitations = InvitationRepository(session)
        self._users = UserRepository(session)
        self._audit = AuditService(session)

    # -- inviting --------------------------------------------------------------

    async def create(
        self,
        organization_id: UUID,
        email: str,
        role: OrganizationRole,
        principal: Principal,
        *,
        invitation_id: UUID | None = None,
        send_email: bool = False,
    ) -> InvitationIssued:
        organization = await self._lock(organization_id)
        actor = await current_role(self._members, organization_id, principal)
        if not can_manage_role(actor, role):
            raise AuthorizationError(f"Your role may not invite a member as {role.value}.")
        issued = await self._issue(
            organization, email, role, invitation_id=invitation_id, send_email=send_email
        )
        await commit_session(self._session)
        return issued

    async def create_owner_invitation(
        self, organization_id: UUID, email: str, *, send_email: bool = False
    ) -> InvitationIssued:
        """Platform operation: replace a lost or unanswered owner invitation."""
        organization = await self._lock(organization_id)
        await self._invitations.revoke_pending(organization_id, _now(), role=OrganizationRole.OWNER)
        issued = await self._issue(
            organization, email, OrganizationRole.OWNER, send_email=send_email
        )
        await commit_session(self._session)
        return issued

    async def create_organization(
        self, data: PlatformOrganizationCreate
    ) -> PlatformOrganizationCreated:
        """Platform operation: a new organization and the invitation of its owner."""
        organization = await new_organization(self._session, data)
        await flush_session(self._session)
        self._audit.record(
            AuditAction.ORGANIZATION_CREATE,
            resource_type="organization",
            resource_id=organization.id,
            details={"name": organization.name, "slug": organization.slug},
            organization_id=organization.id,
        )
        issued = await self._issue(
            organization, data.owner_email, OrganizationRole.OWNER, send_email=data.send_email
        )
        await commit_session(self._session)
        await self._session.refresh(organization)
        return PlatformOrganizationCreated(
            organization=OrganizationRead.model_validate(organization), owner_invitation=issued
        )

    async def resend(
        self,
        organization_id: UUID,
        invitation_id: UUID,
        principal: Principal,
        *,
        send_email: bool = False,
    ) -> InvitationIssued:
        """Replace the token and restart the lifetime; the old tokens stop working."""
        organization, invitation = await self._manage(organization_id, invitation_id, principal)
        now = _now()
        token = new_invitation_token()
        invitation.token_hash = _digest(token)
        invitation.email_token_hash = None
        invitation.expires_at = now + self._lifetime(organization)
        self._record(AuditAction.INVITATION_RESEND, invitation, email_queued=send_email)
        if send_email:
            await queue_invitation_email(self._session, self._settings, invitation)
        await commit_session(self._session)
        return _issued(invitation, token, now, email_queued=send_email)

    async def revoke(
        self, organization_id: UUID, invitation_id: UUID, principal: Principal
    ) -> InvitationRead:
        _, invitation = await self._manage(organization_id, invitation_id, principal)
        now = _now()
        invitation.status = InvitationStatus.REVOKED
        invitation.closed_at = now
        self._record(AuditAction.INVITATION_REVOKE, invitation)
        await commit_session(self._session)
        return InvitationRead.build(invitation, now)

    async def list(
        self, organization_id: UUID, *, page: int, page_size: int, status: InvitationStatus | None
    ) -> Page[InvitationRead]:
        now = _now()
        rows, total = await self._invitations.list_page(
            organization_id,
            status=status,
            now=now,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return build_page([InvitationRead.build(row, now) for row in rows], total, page, page_size)

    # -- answering ---------------------------------------------------------------

    async def preview(self, token: str) -> InvitationPreview:
        organization, invitation = await self._open(token, lock=False)
        return InvitationPreview(
            organization_name=organization.name,
            email=invitation.email,
            role=invitation.role,
            expires_at=invitation.expires_at,
            account_exists=await self._users.get_by_email(invitation.email) is not None,
        )

    async def accept(self, token: str, user_id: UUID) -> MyOrganization:
        organization, invitation = await self._open(token, lock=True)
        user = await self._users.get(user_id)
        if user is None or user.email != invitation.email:
            raise AuthorizationError("This invitation was sent to a different account.")
        membership = await self._join(organization, invitation, user)
        await commit_session(self._session)
        return MyOrganization.build(membership, organization)

    async def register(self, token: str, password: str, auth: AuthService) -> OrganizationSession:
        """Create the invited account and join, atomically."""
        organization, invitation = await self._open(token, lock=True)
        if await self._users.get_by_email(invitation.email) is not None:
            raise ConflictError(
                "An account with this email already exists. Sign in and accept the invitation."
            )
        user = await auth.new_account(invitation.email, password)
        await flush_session(self._session)
        membership = await self._join(organization, invitation, user)
        tokens = auth.issue_session(user)
        await commit_session(self._session)
        return OrganizationSession(
            organization=OrganizationRead.model_validate(organization),
            membership_id=membership.id,
            role=membership.role,
            tokens=tokens,
        )

    async def _join(
        self, organization: Organization, invitation: OrganizationInvitation, user: User
    ) -> OrganizationMembership:
        if await self._members.for_user(organization.id, user.id) is not None:
            raise ConflictError("You already have a membership in this organization.")
        membership = OrganizationMembership(
            id=uuid4(),
            organization_id=organization.id,
            user_id=user.id,
            role=invitation.role,
            status=MembershipStatus.ACTIVE,
        )
        self._members.add(membership)
        invitation.status = InvitationStatus.ACCEPTED
        invitation.closed_at = _now()
        invitation.accepted_by_user_id = user.id
        self._audit.record(
            AuditAction.MEMBER_JOIN,
            resource_type="membership",
            resource_id=membership.id,
            details={
                "user_id": str(user.id),
                "role": invitation.role.value,
                "invitation_id": str(invitation.id),
            },
            actor_user_id=user.id,
            actor_label=f"user:{user.id}",
            organization_id=organization.id,
        )
        return membership

    async def _open(self, token: str, *, lock: bool) -> tuple[Organization, OrganizationInvitation]:
        """The organization and pending invitation behind a token, or one generic 404."""
        digest = hash_invitation_token(token)
        found = await self._invitations.get_by_token_hash(digest) if digest is not None else None
        if found is None or digest is None:
            raise InvalidInvitationError()
        if lock:
            # The organization lock serialises acceptance with revocation,
            # resending and a concurrent acceptance; then look again.
            organization = await self._organizations.lock(found.organization_id)
            found = await self._invitations.get_by_token_hash(digest)
        else:
            organization = await self._organizations.get(found.organization_id)
        if (
            found is None
            or organization is None
            or organization.status is not OrganizationStatus.ACTIVE
            or found.status is not InvitationStatus.PENDING
            or found.expires_at <= _now()
        ):
            raise InvalidInvitationError()
        return organization, found

    # -- helpers -----------------------------------------------------------------

    async def _lock(self, organization_id: UUID) -> Organization:
        organization = await self._organizations.lock(organization_id)
        if organization is None:
            raise NotFoundError(ORGANIZATION_NOT_FOUND)
        return organization

    async def _manage(
        self, organization_id: UUID, invitation_id: UUID, principal: Principal
    ) -> tuple[Organization, OrganizationInvitation]:
        organization = await self._lock(organization_id)
        actor = await current_role(self._members, organization_id, principal)
        invitation = await self._invitations.get(organization_id, invitation_id)
        if invitation is None:
            raise NotFoundError(INVITATION_NOT_FOUND)
        if not can_manage_role(actor, invitation.role):
            raise AuthorizationError(
                f"Your role may not manage an invitation as {invitation.role.value}."
            )
        if invitation.status is not InvitationStatus.PENDING:
            raise ConflictError(f"This invitation is already {invitation.status.value}.")
        return organization, invitation

    @staticmethod
    def _lifetime(organization: Organization) -> timedelta:
        return timedelta(hours=settings_of(organization).invitation_ttl_hours)

    async def _issue(
        self,
        organization: Organization,
        email: str,
        role: OrganizationRole,
        *,
        invitation_id: UUID | None = None,
        send_email: bool = False,
    ) -> InvitationIssued:
        now = _now()
        user = await self._users.get_by_email(email)
        if user is not None:
            membership = await self._members.for_user(organization.id, user.id)
            if membership is not None:
                raise ConflictError(
                    "This user is already a member of the organization."
                    if membership.status is MembershipStatus.ACTIVE
                    else "This user is a deactivated member; activate the membership instead."
                )
        await self._invitations.expire_due(organization.id, email, now)
        token = new_invitation_token()
        invitation = OrganizationInvitation(
            id=invitation_id or uuid4(),
            organization_id=organization.id,
            email=email,
            role=role,
            token_hash=_digest(token),
            status=InvitationStatus.PENDING,
            invited_by_user_id=current_actor_user_id(),
            created_at=now,
            expires_at=now + self._lifetime(organization),
        )
        self._invitations.add(invitation)
        self._record(AuditAction.INVITATION_CREATE, invitation, email_queued=send_email)
        await flush_session(self._session)
        if send_email:
            await queue_invitation_email(self._session, self._settings, invitation)
        return _issued(invitation, token, now, email_queued=send_email)

    def _record(
        self, action: str, invitation: OrganizationInvitation, *, email_queued: bool = False
    ) -> None:
        self._audit.record(
            action,
            resource_type="invitation",
            resource_id=invitation.id,
            details={
                "email": invitation.email,
                "role": invitation.role.value,
                **({"email_queued": True} if email_queued else {}),
            },
            organization_id=invitation.organization_id,
        )


def _digest(token: str) -> str:
    digest = hash_invitation_token(token)
    assert digest is not None
    return digest


def _issued(
    invitation: OrganizationInvitation, token: str, now: datetime, *, email_queued: bool
) -> InvitationIssued:
    return InvitationIssued(
        **InvitationRead.build(invitation, now).model_dump(),
        token=token,
        email_queued=email_queued,
    )
