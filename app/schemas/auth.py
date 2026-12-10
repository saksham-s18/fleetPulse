"""Authentication request and response schemas."""

from pydantic import BaseModel, Field, field_validator

from app.schemas.common import RequestModel
from app.security.email import InvalidEmailError, normalize_email


def _normalise_email(value: object) -> object:
    if isinstance(value, str):
        try:
            return normalize_email(value)
        except InvalidEmailError as exc:
            raise ValueError(str(exc)) from exc
    return value


class LoginRequest(RequestModel):
    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=1, max_length=128)

    _email = field_validator("email", mode="before")(_normalise_email)


class RegisterRequest(RequestModel):
    """Public self-registration payload (always creates a viewer)."""

    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=8, max_length=128)

    _email = field_validator("email", mode="before")(_normalise_email)


class RefreshRequest(RequestModel):
    refresh_token: str = Field(min_length=20, max_length=512)


class LogoutRequest(RequestModel):
    refresh_token: str | None = Field(default=None, min_length=20, max_length=512)


class TokenPair(BaseModel):
    access_token: str
    refresh_token: str
    token_type: str = "bearer"
    expires_in: int = Field(ge=1)
    refresh_expires_in: int = Field(ge=1)
