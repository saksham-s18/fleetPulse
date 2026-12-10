"""The authenticated identity attached to one request."""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from app.security.permissions import Permission, Role


@dataclass(frozen=True, slots=True)
class Principal:
    """An authenticated user or trusted machine client.

    Permissions are resolved from the current database roles on every request,
    so role changes take effect without waiting for existing access tokens to
    expire.
    """

    user_id: UUID | None
    email: str | None
    roles: tuple[Role, ...]
    permissions: frozenset[Permission]
    is_service: bool = False

    @property
    def is_authenticated(self) -> bool:
        return self.user_id is not None or self.is_service

    @property
    def actor_label(self) -> str | None:
        """Stable, non-secret label recorded on alerts and audit events."""
        if self.user_id is not None:
            return f"user:{self.user_id}"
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
    def service(cls, permissions: frozenset[Permission]) -> Principal:
        return cls(
            user_id=None,
            email=None,
            roles=(),
            permissions=permissions,
            is_service=True,
        )
