"""Reusable authentication and authorization dependencies.

Every protected route depends on ``require_permission(...)``; there is no
route-level role comparison. When authentication is explicitly disabled (test
and local development only) a synthetic principal holding every permission is
returned. Staging and production configuration validation forbids that mode.
"""

import hmac
from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Annotated, Any

from fastapi import Depends, Request
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.exceptions import AuthenticationError, AuthorizationError
from app.observability.metrics import AUTHENTICATION_ATTEMPTS, AUTHORIZATION_DECISIONS
from app.repositories.user import UserRepository
from app.security.context import actor_scope
from app.security.permissions import (
    SERVICE_PERMISSIONS,
    Permission,
    permissions_for_roles,
)
from app.security.principal import Principal
from app.security.tokens import TokenError, decode_access_token
from app.services.audit import AuditAction, AuditService
from app.services.transactions import commit_session

bearer_scheme = HTTPBearer(auto_error=False, description="JWT access token")
service_token_scheme = APIKeyHeader(
    name="X-Service-Token",
    auto_error=False,
    description="Internal machine-to-machine token",
)

BearerCredentials = Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)]
ServiceToken = Annotated[str | None, Depends(service_token_scheme)]

ALL_PERMISSIONS = frozenset(Permission)


PermissionDependency = Callable[..., Coroutine[Any, Any, Principal]]


def app_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


async def get_current_principal(
    request: Request,
    credentials: BearerCredentials,
    service_token: ServiceToken,
) -> AsyncIterator[Principal]:
    """Resolve the caller, or raise ``AuthenticationError``.

    A dependency generator keeps the attribution context bound exactly for the
    duration of the request, including the endpoint and its service calls. A
    database session is opened only when a bearer token actually has to be
    resolved, so health checks and unauthenticated local traffic never touch
    PostgreSQL.
    """
    settings = app_settings(request)
    if not settings.auth_enabled:
        principal = Principal.development(ALL_PERMISSIONS)
        with actor_scope(user_id=None, label=None):
            yield principal
        return

    if credentials is not None:
        try:
            claims = decode_access_token(credentials.credentials, settings)
        except TokenError:
            AUTHENTICATION_ATTEMPTS.labels("access", "invalid_token").inc()
            raise AuthenticationError("Invalid or expired access token.") from None
        async with _session_factory(request)() as session:
            user = await UserRepository(session).get(claims.user_id)
            if user is None or not user.is_active or user.token_version != claims.token_version:
                AUTHENTICATION_ATTEMPTS.labels("access", "revoked_or_inactive").inc()
                raise AuthenticationError("Invalid or expired access token.")
            roles = user.role_names
            principal = Principal(
                user_id=user.id,
                email=user.email,
                roles=roles,
                permissions=permissions_for_roles(roles),
            )
    elif service_token is not None:
        configured = settings.internal_service_token
        if configured is None or not hmac.compare_digest(
            service_token, configured.get_secret_value()
        ):
            AUTHENTICATION_ATTEMPTS.labels("service", "invalid_token").inc()
            raise AuthenticationError("Invalid service token.")
        principal = Principal.service(SERVICE_PERMISSIONS)
        AUTHENTICATION_ATTEMPTS.labels("service", "success").inc()
    else:
        raise AuthenticationError()

    with actor_scope(
        user_id=principal.user_id,
        label=principal.actor_label,
        email=principal.email,
    ):
        yield principal


CurrentPrincipalDep = Annotated[Principal, Depends(get_current_principal)]


def _session_factory(request: Request) -> async_sessionmaker[AsyncSession]:
    factory: async_sessionmaker[AsyncSession] | None = getattr(
        request.app.state, "db_session_factory", None
    )
    if factory is None:
        raise RuntimeError("database session factory is not initialized")
    return factory


def require_permission(permission: Permission) -> PermissionDependency:
    """Build a dependency that enforces one explicit permission."""

    async def dependency(request: Request, principal: CurrentPrincipalDep) -> Principal:
        if principal.has_permission(permission):
            AUTHORIZATION_DECISIONS.labels(permission.value, "allowed").inc()
            return principal
        AUTHORIZATION_DECISIONS.labels(permission.value, "denied").inc()
        await _record_denied(request, permission.value)
        raise AuthorizationError("You do not have permission to perform this action.")

    return dependency


def require_any_permission(*permissions: Permission) -> PermissionDependency:
    """Build a dependency that accepts any one of ``permissions``."""

    async def dependency(request: Request, principal: CurrentPrincipalDep) -> Principal:
        if any(principal.has_permission(item) for item in permissions):
            for item in permissions:
                if principal.has_permission(item):
                    AUTHORIZATION_DECISIONS.labels(item.value, "allowed").inc()
                    break
            return principal
        for item in permissions:
            AUTHORIZATION_DECISIONS.labels(item.value, "denied").inc()
        await _record_denied(request, "|".join(item.value for item in permissions))
        raise AuthorizationError("You do not have permission to perform this action.")

    return dependency


async def _record_denied(request: Request, permission_key: str) -> None:
    factory: async_sessionmaker[AsyncSession] | None = getattr(
        request.app.state, "db_session_factory", None
    )
    if factory is None:
        return
    async with factory() as session:
        AuditService(session).record(
            AuditAction.AUTHZ_DENIED,
            resource_type="permission",
            resource_id=permission_key,
            outcome="denied",
        )
        await commit_session(session)


async def require_metrics_access(request: Request) -> None:
    """Protect ``/metrics`` only when ``METRICS_AUTH_TOKEN`` is configured."""
    settings = app_settings(request)
    configured = settings.metrics_auth_token
    if configured is None:
        return
    header = request.headers.get("authorization", "")
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not hmac.compare_digest(
        token.strip(), configured.get_secret_value()
    ):
        raise AuthenticationError("Metrics authentication required.")
