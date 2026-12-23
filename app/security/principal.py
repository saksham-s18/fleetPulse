"""The authenticated identity attached to one request."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from app.models.enums import OrganizationStatus
from app.security.permissions import OrganizationRole, Permission, Role
from app.security.tenancy import DEFAULT_ORGANIZATION_ID


@dataclass(frozen=True, slots=True)
class Principal:
    """An authenticated user, trusted machine client or telematics device.

    Permissions are resolved from the current database roles on every request,
    so role changes take effect without waiting for existing access tokens to
    expire. A device principal carries the vehicle its credential is bound to
    and the credential's public key id; it never carries the secret.

    ``permissions`` are the ones that hold in ``organization_id``, plus the
    deployment-wide ones of the user's platform roles. ``organization_id`` is
    ``None`` when a user has not selected one of several organizations or
    belongs to none; such a principal holds no tenant permission.
    """

    user_id: UUID | None
    email: str | None
    roles: tuple[Role, ...]
    permissions: frozenset[Permission]
    is_service: bool = False
    device_vehicle_id: UUID | None = None
    device_key_id: str | None = None
    organization_id: UUID | None = None
    organization_role: OrganizationRole | None = None
    #: ``None`` when access does not come from a membership (platform roles in
    #: the default organization, services, devices, development mode).
    membership_id: UUID | None = None
    organization_status: OrganizationStatus = OrganizationStatus.ACTIVE
    #: The user must choose an organization before using tenant endpoints.
    organization_choice_required: bool = False

    @property
    def is_device(self) -> bool:
        return self.device_vehicle_id is not None

    @property
    def is_platform(self) -> bool:
        """Holds a platform role (or runs without authentication in development)."""
        return bool(self.roles) or not self.is_authenticated

    @property
    def is_authenticated(self) -> bool:
        return self.user_id is not None or self.is_service or self.is_device

    @property
    def actor_label(self) -> str | None:
        """Stable, non-secret label recorded on alerts and audit events."""
        if self.user_id is not None:
            return f"user:{self.user_id}"
        if self.is_device:
            return f"device:{self.device_key_id}"
        if self.is_service:
            return "service"
        return None

    def has_permission(self, permission: Permission) -> bool:
        return permission in self.permissions

    @classmethod
    def development(cls, permissions: frozenset[Permission]) -> Principal:
        """Identity used only while authentication is explicitly disabled."""
        return cls(
            user_id=None,
            email=None,
            roles=(),
            permissions=permissions,
            is_service=False,
            organization_id=DEFAULT_ORGANIZATION_ID,
            organization_role=OrganizationRole.OWNER,
        )

    @classmethod
    def device(
        cls,
        permissions: frozenset[Permission],
        *,
        vehicle_id: UUID,
        key_id: str,
        organization_id: UUID = DEFAULT_ORGANIZATION_ID,
    ) -> Principal:
        return cls(
            user_id=None,
            email=None,
            roles=(),
            permissions=permissions,
            device_vehicle_id=vehicle_id,
            device_key_id=key_id,
            organization_id=organization_id,
        )

    @classmethod
    def service(cls, permissions: frozenset[Permission]) -> Principal:
        return cls(
            user_id=None,
            email=None,
            roles=(),
            permissions=permissions,
            is_service=True,
            organization_id=DEFAULT_ORGANIZATION_ID,
        )
