"""Which organization a signed-in user acts in, and with which permissions.

The organization comes, in this order, from the request path
(``/organizations/{organization_id}/...``), from the ``X-Organization-ID``
header, or from the user's memberships. A requested organization is only ever a
*selection*: it must be one the user may act in.

Without a selection:

- a user with a platform role acts in the default organization, as before
  organizations existed;
- a user with exactly one usable membership acts in it;
- a user with several must select one (``400 organization_required`` on the
  first tenant endpoint). Endpoints about the account itself keep working.

Platform roles grant deployment-wide permissions everywhere, but tenant
permissions in the default organization only. An operator who needs to see a
customer's fleet has to be invited like anyone else.
"""

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import (
    AuthorizationError,
    FleetPulseError,
    NotFoundError,
)
from app.models.enums import MembershipStatus, OrganizationStatus
from app.models.user import User
from app.repositories.organization import MembershipRepository
from app.security.permissions import (
    ORGANIZATION_ROLE_PERMISSIONS,
    PLATFORM_ONLY_PERMISSIONS,
    OrganizationRole,
    Role,
    permissions_for_roles,
)
from app.security.principal import Principal
from app.security.tenancy import DEFAULT_ORGANIZATION_ID

ORGANIZATION_NOT_FOUND = "Organization not found."
ORGANIZATION_FORBIDDEN = "You are not an active member of this organization."


@dataclass(frozen=True, slots=True)
class RequestedOrganization:
    """An explicit selection. ``in_path`` decides between 404 and 403."""

    id: UUID
    in_path: bool

    def refusal(self) -> FleetPulseError:
        # The same answer whether the organization exists or not.
        if self.in_path:
            return NotFoundError(ORGANIZATION_NOT_FOUND)
        return AuthorizationError(ORGANIZATION_FORBIDDEN)


async def resolve_principal(
    session: AsyncSession, user: User, requested: RequestedOrganization | None
) -> Principal:
    """Build the principal of ``user``; raises when ``requested`` is not usable."""
    roles = user.role_names
    platform_permissions = permissions_for_roles(roles)
    memberships = {
        membership.organization_id: (membership, status)
        for membership, status in await MembershipRepository(session).list_for_user(user.id)
        if membership.status is MembershipStatus.ACTIVE
    }

    selected: UUID | None
    if requested is not None:
        selected = requested.id
    elif roles:
        selected = DEFAULT_ORGANIZATION_ID
    elif len(memberships) == 1:
        selected = next(iter(memberships))
    else:
        usable = [
            organization_id
            for organization_id, (_, status) in memberships.items()
            if status is OrganizationStatus.ACTIVE
        ]
        selected = usable[0] if len(usable) == 1 else None

    permissions = platform_permissions & PLATFORM_ONLY_PERMISSIONS
    if selected is None:
        return Principal(
            user_id=user.id,
            email=user.email,
            roles=roles,
            permissions=permissions,
            organization_choice_required=bool(memberships),
        )

    membership, status = memberships.get(selected, (None, OrganizationStatus.ACTIVE))
    role: OrganizationRole | None = None
    if membership is not None:
        role = membership.role
        if status is OrganizationStatus.ACTIVE:
            permissions |= ORGANIZATION_ROLE_PERMISSIONS[role]
    if selected == DEFAULT_ORGANIZATION_ID and roles:
        permissions |= platform_permissions
        if Role.FLEET_ADMIN in roles:
            role = OrganizationRole.OWNER
    elif membership is None:
        assert requested is not None
        raise requested.refusal()

    return Principal(
        user_id=user.id,
        email=user.email,
        roles=roles,
        permissions=permissions,
        organization_id=selected,
        organization_role=role,
        membership_id=membership.id if membership is not None else None,
        organization_status=status,
    )
