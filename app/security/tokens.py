"""JWT access tokens and opaque refresh tokens.

Access tokens are short-lived signed JWTs carrying only the user id, the
user's token version and standard claims. Refresh tokens are random opaque
values; only their SHA-256 digest is stored, so a database leak cannot be used
to mint sessions.
"""

import hashlib
import secrets
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

import jwt

from app.core.config import Settings


class TokenError(Exception):
    """The supplied access token is missing, malformed, expired or invalid."""


@dataclass(frozen=True, slots=True)
class AccessTokenClaims:
    """Validated claims of an access token."""

    user_id: UUID
    token_version: int


def create_access_token(user_id: UUID, token_version: int, settings: Settings) -> tuple[str, int]:
    """Return a signed access token and its lifetime in seconds."""
    now = datetime.now(UTC)
    lifetime = settings.auth_access_token_ttl_seconds
    payload = {
        "sub": str(user_id),
        "iss": settings.auth_jwt_issuer,
        "aud": settings.auth_jwt_audience,
        "iat": now,
        "exp": now + timedelta(seconds=lifetime),
        "jti": uuid.uuid4().hex,
        "typ": "access",
        "tv": token_version,
    }
    token = jwt.encode(
        payload,
        settings.auth_jwt_secret.get_secret_value(),
        algorithm=settings.auth_jwt_algorithm,
    )
    return token, lifetime


def decode_access_token(token: str, settings: Settings) -> AccessTokenClaims:
    """Validate signature/claims and return the identity they describe."""
    try:
        payload = jwt.decode(
            token,
            settings.auth_jwt_secret.get_secret_value(),
            algorithms=[settings.auth_jwt_algorithm],
            issuer=settings.auth_jwt_issuer,
            audience=settings.auth_jwt_audience,
            options={"require": ["exp", "iat", "sub", "iss", "aud", "jti"]},
        )
    except jwt.PyJWTError as exc:
        raise TokenError("access token is invalid or expired") from exc

    if payload.get("typ") != "access":
        raise TokenError("unexpected token type")
    raw_subject = payload.get("sub")
    raw_version = payload.get("tv")
    if not isinstance(raw_subject, str) or not isinstance(raw_version, int):
        raise TokenError("access token is missing required claims")
    try:
        user_id = UUID(raw_subject)
    except ValueError as exc:
        raise TokenError("access token subject is invalid") from exc
    return AccessTokenClaims(user_id=user_id, token_version=raw_version)


def new_refresh_token() -> str:
    """Return a high-entropy opaque refresh token."""
    return secrets.token_urlsafe(48)


def hash_refresh_token(token: str) -> str:
    """Return the stable digest persisted for an opaque refresh token."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def refresh_token_expiry(settings: Settings) -> datetime:
    return datetime.now(UTC) + timedelta(seconds=settings.auth_refresh_token_ttl_seconds)
