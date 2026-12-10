"""User provisioning and read schemas."""

from datetime import datetime
from typing import Self
from uuid import UUID

from pydantic import Field, field_validator

from app.models.user import User
from app.schemas.common import RequestModel
from app.security.email import InvalidEmailError, normalize_email
from app.security.permissions import Role


def _normalise_email(value: object) -> object:
    if isinstance(value, str):
        try:
            return normalize_email(value)
        except InvalidEmailError as exc:
            raise ValueError(str(exc)) from exc
    return value


class UserCreate(RequestModel):
    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=8, max_length=128)
    roles: list[Role] = Field(default_factory=lambda: [Role.VIEWER], min_length=1)

    _email = field_validator("email", mode="before")(_normalise_email)


class UserUpdate(RequestModel):
    is_active: bool | None = None
    roles: list[Role] | None = Field(default=None, min_length=1)
    password: str | None = Field(default=None, min_length=8, max_length=128)


class UserRead(RequestModel):
    id: UUID
    email: str
    roles: list[Role]
    is_active: bool
    last_login_at: datetime | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_user(cls, user: User) -> Self:
        return cls(
            id=user.id,
            email=user.email,
            roles=list(user.role_names),
            is_active=user.is_active,
            last_login_at=user.last_login_at,
            created_at=user.created_at,
            updated_at=user.updated_at,
        )
