"""The authenticated identity attached to one request."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from app.security.permissions import Permission, Role


@dataclass(frozen=True, slots=True)
class Principal:
    """An authenticated user, trusted machine client or telematics device.

    Permissions are resolved from the current database roles on every request,
    so role changes take effect without waiting for existing access tokens to
    expire. A device principal carries the vehicle its credential is bound to
    and the credential's public key id; it never carries the secret.
    """

    user_id: UUID | None
    email: str | None
    roles: tuple[Role, ...]
    permissions: frozenset[Permission]
    is_service: bool = False
    device_vehicle_id: UUID | None = None
    device_key_id: str | None = None

    @property
    def is_device(self) -> bool:
        return self.device_vehicle_id is not None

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
        )

    @classmethod
    def device(
        cls,
        permissions: frozenset[Permission],
        *,
        vehicle_id: UUID,
        key_id: str,
    ) -> Principal:
        return cls(
            user_id=None,
            email=None,
            roles=(),
            permissions=permissions,
            device_vehicle_id=vehicle_id,
            device_key_id=key_id,
        )

    @classmethod
    def service(cls, permissions: frozenset[Permission]) -> Principal:
        return cls(
            user_id=None,
            email=None,
            roles=(),
            permissions=permissions,
            is_service=True,
        )
