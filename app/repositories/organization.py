"""Persistence queries for organizations, memberships and invitations.

These tables are not covered by the automatic tenant filter (they define the
tenants), so every by-id query here takes the organization explicitly.
"""

from datetime import datetime
from uuid import UUID

from sqlalchemy import ColumnElement, and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.enums import InvitationStatus, MembershipStatus, OrganizationStatus
from app.models.organization import (
    Organization,
    OrganizationInvitation,
    OrganizationMembership,
)
from app.models.user import User
from app.security.permissions import OrganizationRole


class OrganizationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, organization: Organization) -> None:
        self._session.add(organization)

    async def get(self, organization_id: UUID) -> Organization | None:
        return await self._session.get(Organization, organization_id)

    async def lock(self, organization_id: UUID) -> Organization | None:
        """Serialise membership and lifecycle changes of one organization.

        ``FOR NO KEY UPDATE``: rows that merely reference the organization
        (every fleet insert takes a key-share lock on it) are not blocked.
        """
        return (
            await self._session.execute(
                select(Organization)
                .where(Organization.id == organization_id)
                .with_for_update(key_share=True)
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()

    async def slug_exists(self, slug: str) -> bool:
        return (
            await self._session.scalar(select(Organization.id).where(Organization.slug == slug))
        ) is not None

    async def list_page(
        self, *, status: OrganizationStatus | None, query: str | None, offset: int, limit: int
    ) -> tuple[list[Organization], int]:
        filters: list[ColumnElement[bool]] = []
        if status is not None:
            filters.append(Organization.status == status)
        if query:
            filters.append(
                or_(
                    Organization.name.icontains(query, autoescape=True),
                    Organization.slug.icontains(query, autoescape=True),
                )
            )
        total = await self._session.scalar(
            select(func.count()).select_from(Organization).where(*filters)
        )
        rows = await self._session.scalars(
            select(Organization)
            .where(*filters)
            .order_by(Organization.created_at.desc(), Organization.id)
            .offset(offset)
            .limit(limit)
        )
        return list(rows), int(total or 0)


class MembershipRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, membership: OrganizationMembership) -> None:
        self._session.add(membership)

    async def delete(self, membership: OrganizationMembership) -> None:
        await self._session.delete(membership)

    async def list_for_user(
        self, user_id: UUID
    ) -> list[tuple[OrganizationMembership, OrganizationStatus]]:
        rows = await self._session.execute(
            select(OrganizationMembership, Organization.status)
            .join(Organization, Organization.id == OrganizationMembership.organization_id)
            .where(OrganizationMembership.user_id == user_id)
        )
        return [(membership, status) for membership, status in rows]

    async def list_organizations(
        self, user_id: UUID
    ) -> list[tuple[OrganizationMembership, Organization]]:
        rows = await self._session.execute(
            select(OrganizationMembership, Organization)
            .join(Organization, Organization.id == OrganizationMembership.organization_id)
            .where(OrganizationMembership.user_id == user_id)
            .order_by(Organization.name, Organization.id)
        )
        return [(membership, organization) for membership, organization in rows]

    async def get(
        self, organization_id: UUID, membership_id: UUID
    ) -> tuple[OrganizationMembership, User] | None:
        """Re-read from the database: callers hold the organization lock."""
        row = (
            await self._session.execute(
                select(OrganizationMembership, User)
                .join(User, User.id == OrganizationMembership.user_id)
                .where(
                    OrganizationMembership.organization_id == organization_id,
                    OrganizationMembership.id == membership_id,
                )
                .execution_options(populate_existing=True)
            )
        ).one_or_none()
        return None if row is None else (row[0], row[1])

    async def for_user(self, organization_id: UUID, user_id: UUID) -> OrganizationMembership | None:
        return (
            await self._session.execute(
                select(OrganizationMembership)
                .where(
                    OrganizationMembership.organization_id == organization_id,
                    OrganizationMembership.user_id == user_id,
                )
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()

    async def list_page(
        self,
        organization_id: UUID,
        *,
        role: OrganizationRole | None,
        status: MembershipStatus | None,
        query: str | None,
        offset: int,
        limit: int,
    ) -> tuple[list[tuple[OrganizationMembership, User]], int]:
        filters: list[ColumnElement[bool]] = [
            OrganizationMembership.organization_id == organization_id
        ]
        if role is not None:
            filters.append(OrganizationMembership.role == role)
        if status is not None:
            filters.append(OrganizationMembership.status == status)
        if query:
            filters.append(User.email.icontains(query, autoescape=True))
        joined = select(OrganizationMembership, User).join(
            User, User.id == OrganizationMembership.user_id
        )
        total = await self._session.scalar(
            select(func.count())
            .select_from(OrganizationMembership)
            .join(User, User.id == OrganizationMembership.user_id)
            .where(*filters)
        )
        rows = await self._session.execute(
            joined.where(*filters)
            .order_by(OrganizationMembership.created_at.desc(), OrganizationMembership.id)
            .offset(offset)
            .limit(limit)
        )
        return [(membership, user) for membership, user in rows], int(total or 0)

    async def count_members(self, organization_id: UUID) -> int:
        return int(
            await self._session.scalar(
                select(func.count())
                .select_from(OrganizationMembership)
                .where(
                    OrganizationMembership.organization_id == organization_id,
                    OrganizationMembership.status == MembershipStatus.ACTIVE,
                )
            )
            or 0
        )

    async def has_other_owner(self, organization_id: UUID, membership_id: UUID) -> bool:
        """Whether an owner besides ``membership_id`` can actually sign in and act."""
        return (
            await self._session.scalar(
                select(OrganizationMembership.id)
                .join(User, User.id == OrganizationMembership.user_id)
                .where(
                    OrganizationMembership.organization_id == organization_id,
                    OrganizationMembership.id != membership_id,
                    OrganizationMembership.role == OrganizationRole.OWNER,
                    OrganizationMembership.status == MembershipStatus.ACTIVE,
                    User.is_active.is_(True),
                )
                .limit(1)
            )
        ) is not None


class InvitationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, invitation: OrganizationInvitation) -> None:
        self._session.add(invitation)

    async def get(
        self, organization_id: UUID, invitation_id: UUID
    ) -> OrganizationInvitation | None:
        return (
            await self._session.execute(
                select(OrganizationInvitation)
                .where(
                    OrganizationInvitation.organization_id == organization_id,
                    OrganizationInvitation.id == invitation_id,
                )
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()

    async def get_by_token_hash(self, token_hash: str) -> OrganizationInvitation | None:
        return (
            await self._session.execute(
                select(OrganizationInvitation)
                .where(
                    or_(
                        OrganizationInvitation.token_hash == token_hash,
                        OrganizationInvitation.email_token_hash == token_hash,
                    )
                )
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()

    async def expire_due(self, organization_id: UUID, email: str, now: datetime) -> None:
        """Close expired pending invitations so a new one can take their place."""
        await self._session.execute(
            update(OrganizationInvitation)
            .where(
                OrganizationInvitation.organization_id == organization_id,
                OrganizationInvitation.email == email,
                OrganizationInvitation.status == InvitationStatus.PENDING,
                OrganizationInvitation.expires_at <= now,
            )
            .values(status=InvitationStatus.EXPIRED, closed_at=now)
            .execution_options(synchronize_session=False)
        )

    async def revoke_pending(
        self,
        organization_id: UUID,
        now: datetime,
        *,
        invited_by: UUID | None = None,
        role: OrganizationRole | None = None,
    ) -> int:
        """Revoke pending invitations, optionally only one inviter's or one role's."""
        filters = [
            OrganizationInvitation.organization_id == organization_id,
            OrganizationInvitation.status == InvitationStatus.PENDING,
        ]
        if invited_by is not None:
            filters.append(OrganizationInvitation.invited_by_user_id == invited_by)
        if role is not None:
            filters.append(OrganizationInvitation.role == role)
        result = await self._session.execute(
            update(OrganizationInvitation)
            .where(*filters)
            .values(status=InvitationStatus.REVOKED, closed_at=now)
            .execution_options(synchronize_session=False)
        )
        return int(getattr(result, "rowcount", 0) or 0)

    async def list_page(
        self,
        organization_id: UUID,
        *,
        status: InvitationStatus | None,
        now: datetime,
        offset: int,
        limit: int,
    ) -> tuple[list[OrganizationInvitation], int]:
        filters: list[ColumnElement[bool]] = [
            OrganizationInvitation.organization_id == organization_id
        ]
        # A pending row past its expiry is expired, whether or not it was closed yet.
        overdue = and_(
            OrganizationInvitation.status == InvitationStatus.PENDING,
            OrganizationInvitation.expires_at <= now,
        )
        if status is InvitationStatus.EXPIRED:
            filters.append(or_(OrganizationInvitation.status == status, overdue))
        elif status is not None:
            filters.append(OrganizationInvitation.status == status)
            if status is InvitationStatus.PENDING:
                filters.append(OrganizationInvitation.expires_at > now)
        total = await self._session.scalar(
            select(func.count()).select_from(OrganizationInvitation).where(*filters)
        )
        rows = await self._session.scalars(
            select(OrganizationInvitation)
            .where(*filters)
            .order_by(OrganizationInvitation.created_at.desc(), OrganizationInvitation.id)
            .offset(offset)
            .limit(limit)
        )
        return list(rows), int(total or 0)
