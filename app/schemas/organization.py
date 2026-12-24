"""Organization, membership and invitation schemas."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.models.enums import InvitationStatus, MembershipStatus, OrganizationStatus
from app.models.organization import (
    Organization,
    OrganizationInvitation,
    OrganizationMembership,
)
from app.models.user import User
from app.schemas.auth import TokenPair
from app.schemas.common import RequestModel
from app.security.email import InvalidEmailError, normalize_email
from app.security.permissions import OrganizationRole, Permission

SLUG_PATTERN = r"^[a-z0-9](?:[a-z0-9-]{1,61}[a-z0-9])$"
#: IANA names only by shape; the value is display metadata, never a file path.
TIMEZONE_PATTERN = r"^(UTC|[A-Za-z][A-Za-z0-9_+-]*(/[A-Za-z0-9_+-]+){1,2})$"
PHONE_PATTERN = r"^\+?[0-9 ()./-]{3,32}$"

Slug = Annotated[str, Field(min_length=3, max_length=63, pattern=SLUG_PATTERN)]
Name = Annotated[str, Field(min_length=1, max_length=200)]
Country = Annotated[str, Field(pattern=r"^[A-Z]{2}$", description="ISO 3166-1 alpha-2.")]
Email = Annotated[str, Field(min_length=3, max_length=320)]
Token = Annotated[str, Field(min_length=1, max_length=128)]


def _email(value: object) -> object:
    if isinstance(value, str):
        try:
            return normalize_email(value)
        except InvalidEmailError as exc:
            raise ValueError(str(exc)) from exc
    return value


class OrganizationProfile(RequestModel):
    name: Name
    slug: Slug | None = Field(
        default=None, description="Permanent identifier; generated from the name when omitted."
    )
    contact_email: Email | None = None
    contact_phone: str | None = Field(default=None, pattern=PHONE_PATTERN)
    country: Country | None = None

    _contact = field_validator("contact_email", mode="before")(_email)


class OrganizationUpdate(RequestModel):
    name: Name | None = None
    contact_email: Email | None = None
    contact_phone: str | None = Field(default=None, pattern=PHONE_PATTERN)
    country: Country | None = None

    _contact = field_validator("contact_email", mode="before")(_email)


class OrganizationRegister(RequestModel):
    """Create an organization together with the account of its first owner."""

    organization: OrganizationProfile
    email: Email
    password: str = Field(min_length=8, max_length=128)

    _owner = field_validator("email", mode="before")(_email)


class OrganizationSettings(RequestModel):
    """Per-organization behaviour. Every value has a default."""

    timezone: str = Field(default="UTC", max_length=64, pattern=TIMEZONE_PATTERN)
    distance_unit: Literal["km", "mi"] = "km"
    gps_stale_after_seconds: int = Field(
        default=300, ge=10, le=86_400, description="A position older than this is stale."
    )
    device_offline_after_seconds: int = Field(
        default=900, ge=10, le=604_800, description="Silence after which a device is offline."
    )
    license_expiry_warning_days: int = Field(default=30, ge=0, le=365)
    suspicious_auth_failure_threshold: int = Field(
        default=5,
        ge=1,
        le=1000,
        description="Failed authentications in 24 hours that flag a device as suspicious.",
    )
    invitation_ttl_hours: int = Field(default=72, ge=1, le=720)

    @model_validator(mode="after")
    def _offline_after_stale(self) -> Self:
        if self.device_offline_after_seconds < self.gps_stale_after_seconds:
            raise ValueError(
                "device_offline_after_seconds must not be less than gps_stale_after_seconds"
            )
        return self


class OrganizationSettingsUpdate(RequestModel):
    """Partial change; the result is validated as a whole."""

    timezone: str | None = None
    distance_unit: Literal["km", "mi"] | None = None
    gps_stale_after_seconds: int | None = None
    device_offline_after_seconds: int | None = None
    license_expiry_warning_days: int | None = None
    suspicious_auth_failure_threshold: int | None = None
    invitation_ttl_hours: int | None = None


class OrganizationRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    slug: str
    status: OrganizationStatus
    contact_email: str | None
    contact_phone: str | None
    country: str | None
    status_reason: str | None
    status_changed_at: datetime | None
    created_at: datetime
    updated_at: datetime


class OrganizationPlatformRead(OrganizationRead):
    member_count: int


class MyOrganization(BaseModel):
    """One of the caller's organizations and what they are in it."""

    organization: OrganizationRead
    membership_id: UUID
    role: OrganizationRole
    membership_status: MembershipStatus

    @classmethod
    def build(cls, membership: OrganizationMembership, organization: Organization) -> Self:
        return cls(
            organization=OrganizationRead.model_validate(organization),
            membership_id=membership.id,
            role=membership.role,
            membership_status=membership.status,
        )


class OrganizationSession(BaseModel):
    """A new account's organization and its first session."""

    organization: OrganizationRead
    membership_id: UUID
    role: OrganizationRole
    tokens: TokenPair


class ReasonBody(RequestModel):
    reason: str | None = Field(default=None, min_length=1, max_length=300)


class SuspendBody(RequestModel):
    reason: str = Field(min_length=1, max_length=300)


class OwnershipTransfer(RequestModel):
    membership_id: UUID


class MemberRoleUpdate(RequestModel):
    role: OrganizationRole


class MemberRead(BaseModel):
    id: UUID
    user_id: UUID
    email: str
    role: OrganizationRole
    status: MembershipStatus
    #: Whether the account itself may sign in (managed by the platform).
    account_active: bool
    last_login_at: datetime | None
    joined_at: datetime
    deactivated_at: datetime | None

    @classmethod
    def build(cls, membership: OrganizationMembership, user: User) -> Self:
        return cls(
            id=membership.id,
            user_id=user.id,
            email=user.email,
            role=membership.role,
            status=membership.status,
            account_active=user.is_active,
            last_login_at=user.last_login_at,
            joined_at=membership.created_at,
            deactivated_at=membership.deactivated_at,
        )


SendEmail = Annotated[
    bool,
    Field(
        description="Also e-mail the invitation to this address, with a code of its own. The "
        "token in the response works either way. Refused when the deployment sends no e-mail."
    ),
]


class InvitationCreate(RequestModel):
    email: Email
    role: OrganizationRole
    send_email: SendEmail = False

    _invitee = field_validator("email", mode="before")(_email)


class InvitationResend(RequestModel):
    send_email: SendEmail = False


class OwnerInvitationCreate(RequestModel):
    email: Email
    send_email: SendEmail = False

    _invitee = field_validator("email", mode="before")(_email)


class InvitationRead(BaseModel):
    id: UUID
    email: str
    role: OrganizationRole
    status: InvitationStatus
    invited_by_user_id: UUID | None
    created_at: datetime
    expires_at: datetime
    closed_at: datetime | None

    @classmethod
    def build(cls, invitation: OrganizationInvitation, now: datetime) -> Self:
        overdue = invitation.status is InvitationStatus.PENDING and invitation.expires_at <= now
        return cls(
            id=invitation.id,
            email=invitation.email,
            role=invitation.role,
            status=InvitationStatus.EXPIRED if overdue else invitation.status,
            invited_by_user_id=invitation.invited_by_user_id,
            created_at=invitation.created_at,
            expires_at=invitation.expires_at,
            closed_at=invitation.closed_at,
        )


class InvitationIssued(InvitationRead):
    """Returned once, to the inviter. The token cannot be retrieved again."""

    token: str
    #: An e-mail was queued as well; follow it in ``/notification-deliveries``.
    email_queued: bool = False


class InvitationToken(RequestModel):
    token: Token


class InvitationRegister(RequestModel):
    """Accept an invitation by creating the invited account."""

    token: Token
    password: str = Field(min_length=8, max_length=128)


class InvitationPreview(BaseModel):
    organization_name: str
    email: str
    role: OrganizationRole
    expires_at: datetime
    #: ``true``: sign in and call ``/invitations/accept``; otherwise call
    #: ``/invitations/register`` with a password.
    account_exists: bool


class PlatformOrganizationCreate(OrganizationProfile):
    owner_email: Email
    send_email: SendEmail = False

    _owner = field_validator("owner_email", mode="before")(_email)


class PlatformOrganizationCreated(BaseModel):
    organization: OrganizationRead
    owner_invitation: InvitationIssued


class RoleRead(BaseModel):
    role: OrganizationRole
    permissions: list[Permission]
    #: Roles a holder of this role may grant, change and remove.
    manages: list[OrganizationRole]
