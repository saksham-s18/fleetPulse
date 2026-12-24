"""Who is told about an event, and on which channel.

A recipient must, *now*, be an active member of an active organization with an
active account and the permission to read what the notification is about. Within
that group the member's preference decides; without one, the member's role does
(the category's audience), so nobody is told about work that is not theirs.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.enums import (
    AlertSeverity,
    MembershipStatus,
    NotificationCategory,
    OrganizationStatus,
)
from app.models.notification import NotificationPreference
from app.models.organization import Organization, OrganizationMembership
from app.models.user import User, UserRole
from app.security.permissions import (
    ORGANIZATION_ROLE_PERMISSIONS,
    OrganizationRole,
    Permission,
    Role,
    permissions_for_roles,
)
from app.security.tenancy import DEFAULT_ORGANIZATION_ID
from app.services.notifications.catalog import CATEGORIES, FALLBACK_AUDIENCE, SEVERITY_RANK

#: What a platform role amounts to inside the default organization, the only
#: one where platform roles grant tenant permissions.
_PLATFORM_EQUIVALENT: dict[Role, OrganizationRole] = {
    Role.FLEET_ADMIN: OrganizationRole.OWNER,
    Role.ALERT_OPERATOR: OrganizationRole.DISPATCHER,
    Role.VIEWER: OrganizationRole.ANALYST,
    Role.REPLAY_OPERATOR: OrganizationRole.ANALYST,
}


@dataclass(frozen=True, slots=True)
class Candidate:
    """A member who can act in the organization right now."""

    user_id: UUID
    email: str
    roles: frozenset[OrganizationRole]
    permissions: frozenset[Permission]


@dataclass(frozen=True, slots=True)
class Choice:
    """What one member receives of one category."""

    in_app: bool
    in_app_min_severity: AlertSeverity
    email: bool
    email_min_severity: AlertSeverity
    #: False: derived from the member's role, not chosen by the member.
    customized: bool = False

    def wants_in_app(self, severity: AlertSeverity) -> bool:
        return self.in_app and _at_least(severity, self.in_app_min_severity)

    def wants_email(self, severity: AlertSeverity) -> bool:
        return self.email and _at_least(severity, self.email_min_severity)


def _at_least(severity: AlertSeverity, minimum: AlertSeverity) -> bool:
    return SEVERITY_RANK[severity] >= SEVERITY_RANK[minimum]


def _candidate(
    organization_id: UUID,
    user_id: UUID,
    email: str,
    membership_role: OrganizationRole | None,
    platform_roles: Iterable[Role],
) -> Candidate | None:
    """The same rule as ``resolve_principal``, for somebody who is not calling."""
    roles: set[OrganizationRole] = set()
    permissions: frozenset[Permission] = frozenset()
    if membership_role is not None:
        roles.add(membership_role)
        permissions |= ORGANIZATION_ROLE_PERMISSIONS[membership_role]
    if organization_id == DEFAULT_ORGANIZATION_ID:
        held = tuple(platform_roles)
        roles.update(_PLATFORM_EQUIVALENT[role] for role in held)
        permissions |= permissions_for_roles(held)
    if not roles:
        return None
    return Candidate(user_id, email, frozenset(roles), permissions)


async def load_candidates(
    session: AsyncSession, organization_id: UUID, *, user_id: UUID | None = None
) -> list[Candidate]:
    """Everybody (or one user) who can act in the organization; empty if it is inactive."""
    status = await session.scalar(
        select(Organization.status).where(Organization.id == organization_id)
    )
    if status is not OrganizationStatus.ACTIVE:
        return []
    members = select(User.id, User.email, OrganizationMembership.role).join(
        OrganizationMembership,
        (OrganizationMembership.user_id == User.id)
        & (OrganizationMembership.organization_id == organization_id)
        & (OrganizationMembership.status == MembershipStatus.ACTIVE),
        isouter=organization_id == DEFAULT_ORGANIZATION_ID,
    )
    members = members.where(User.is_active.is_(True))
    platform: dict[UUID, list[Role]] = {}
    if user_id is not None:
        members = members.where(User.id == user_id)
    if organization_id == DEFAULT_ORGANIZATION_ID:
        held = select(UserRole.user_id, UserRole.role)
        if user_id is not None:
            held = held.where(UserRole.user_id == user_id)
        for holder, role in await session.execute(held):
            platform.setdefault(holder, []).append(role)
        members = members.where(
            OrganizationMembership.id.is_not(None) | User.id.in_(select(UserRole.user_id))
        )
    found = [
        _candidate(organization_id, identifier, email, role, platform.get(identifier, ()))
        for identifier, email, role in (await session.execute(members.order_by(User.id)))
    ]
    return [candidate for candidate in found if candidate is not None]


def default_choice(
    candidate: Candidate, category: NotificationCategory, *, audience_exists: bool
) -> Choice:
    """Without a preference: the inbox for the responsible, e-mail when critical."""
    audience = CATEGORIES[category].audience if audience_exists else FALLBACK_AUDIENCE
    responsible = not candidate.roles.isdisjoint(audience)
    return Choice(
        in_app=responsible,
        in_app_min_severity=AlertSeverity.INFO,
        email=responsible,
        email_min_severity=AlertSeverity.CRITICAL,
    )


@dataclass(frozen=True, slots=True)
class Directory:
    """The members of one organization and their preferences, read once."""

    candidates: list[Candidate]
    chosen: dict[tuple[UUID, NotificationCategory], Choice]
    _staffed: dict[NotificationCategory, bool] = field(
        default_factory=dict, init=False, repr=False, compare=False
    )

    @classmethod
    async def load(cls, session: AsyncSession, organization_id: UUID) -> Directory:
        candidates = await load_candidates(session, organization_id)
        rows = await session.scalars(
            select(NotificationPreference).where(
                NotificationPreference.organization_id == organization_id
            )
        )
        return cls(
            candidates,
            {
                (row.user_id, row.category): Choice(
                    row.in_app,
                    row.in_app_min_severity,
                    row.email,
                    row.email_min_severity,
                    customized=True,
                )
                for row in rows
            },
        )

    def choice(self, candidate: Candidate, category: NotificationCategory) -> Choice:
        chosen = self.chosen.get((candidate.user_id, category))
        if chosen is not None:
            return chosen
        return default_choice(candidate, category, audience_exists=self._audience_exists(category))

    def _audience_exists(self, category: NotificationCategory) -> bool:
        """Whether anybody holds a responsible role; asked once per member, answered once."""
        if category not in self._staffed:
            rule = CATEGORIES[category]
            self._staffed[category] = any(
                rule.permission in member.permissions and not member.roles.isdisjoint(rule.audience)
                for member in self.candidates
            )
        return self._staffed[category]

    def may_know(self, candidate: Candidate, category: NotificationCategory) -> bool:
        return CATEGORIES[category].permission in candidate.permissions

    def recipients(
        self, category: NotificationCategory, severity: AlertSeverity
    ) -> list[tuple[Candidate, bool, bool]]:
        """``(member, in the inbox, by e-mail)`` for everybody told at all."""
        told = []
        for candidate in self.candidates:
            if not self.may_know(candidate, category):
                continue
            choice = self.choice(candidate, category)
            in_app, email = choice.wants_in_app(severity), choice.wants_email(severity)
            if in_app or email:
                told.append((candidate, in_app, email))
        return told

    def find(self, user_id: UUID) -> Candidate | None:
        return next((item for item in self.candidates if item.user_id == user_id), None)
