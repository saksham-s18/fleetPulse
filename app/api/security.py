"""Reusable authentication and authorization dependencies.

Every protected route depends on ``require_permission(...)``; there is no
route-level role comparison. When authentication is explicitly disabled (test
and local development only) a synthetic principal holding every permission is
returned. Staging and production configuration validation forbids that mode.
"""

import hmac
from collections.abc import AsyncIterator, Callable, Coroutine
from dataclasses import replace
from typing import Annotated, Any
from uuid import UUID

from fastapi import Depends, Header, Request
from fastapi.security import APIKeyHeader, HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.context import bind_log_context
from app.core.exceptions import (
    AuthenticationError,
    AuthorizationError,
    BadRequestError,
    FleetPulseError,
    OrganizationInactiveError,
    OrganizationRequiredError,
    RateLimitedError,
)
from app.models.enums import OrganizationStatus
from app.observability.metrics import AUTHENTICATION_ATTEMPTS, AUTHORIZATION_DECISIONS
from app.repositories.organization import OrganizationRepository
from app.repositories.user import UserRepository
from app.security.context import actor_scope
from app.security.device_tokens import parse_device_token
from app.security.permissions import (
    PLATFORM_ONLY_PERMISSIONS,
    SERVICE_PERMISSIONS,
    Permission,
)
from app.security.principal import Principal
from app.security.rate_limit import FailureLimiter
from app.security.tenancy import NO_ORGANIZATION_ID, tenant_scope
from app.security.tokens import TokenError, decode_access_token
from app.services.audit import AuditAction, AuditService
from app.services.device_credentials import INVALID_DEVICE_CREDENTIAL, DeviceCredentialService
from app.services.tenant_resolution import RequestedOrganization, resolve_principal
from app.services.transactions import commit_session

bearer_scheme = HTTPBearer(auto_error=False, description="JWT access token")
ORGANIZATION_HEADER = "X-Organization-ID"

service_token_scheme = APIKeyHeader(
    name="X-Service-Token",
    auto_error=False,
    description="Internal machine-to-machine token",
)

device_token_scheme = APIKeyHeader(
    name="X-Device-Token",
    auto_error=False,
    description="Per-device credential (fpd_<key id>.<secret>); GPS ingestion only",
)

BearerCredentials = Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)]
ServiceToken = Annotated[str | None, Depends(service_token_scheme)]
DeviceToken = Annotated[str | None, Depends(device_token_scheme)]

OrganizationHeader = Annotated[
    str | None,
    Header(
        alias=ORGANIZATION_HEADER,
        description=(
            "Organization to act in. Needed only by users who belong to several; "
            "membership is verified on every request."
        ),
    ),
]

ALL_PERMISSIONS = frozenset(Permission)


PermissionDependency = Callable[..., Coroutine[Any, Any, Principal]]


def app_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


async def get_current_principal(
    request: Request,
    credentials: BearerCredentials,
    service_token: ServiceToken,
    device_token: DeviceToken,
    organization_header: OrganizationHeader = None,
) -> AsyncIterator[Principal]:
    """Resolve the caller, or raise ``AuthenticationError``.

    A dependency generator keeps the attribution context bound exactly for the
    duration of the request, including the endpoint and its service calls. A
    database session is opened only when a bearer token actually has to be
    resolved, so health checks and unauthenticated local traffic never touch
    PostgreSQL.
    """
    settings = app_settings(request)
    requested = _requested_organization(request, organization_header)
    if not settings.auth_enabled:
        principal = Principal.development(ALL_PERMISSIONS)
        if requested is not None and requested.id != principal.organization_id:
            principal = replace(principal, organization_id=requested.id)
            async with session_factory(request)() as session:
                if await OrganizationRepository(session).get(requested.id) is None:
                    raise requested.refusal()
        with (
            actor_scope(user_id=None, label=None),
            tenant_scope(principal.organization_id),
        ):
            yield principal
        return

    if device_token is not None:
        if credentials is not None or service_token is not None:
            # A device credential is never combined with another identity:
            # the result would be ambiguous about whose vehicle is reported.
            AUTHENTICATION_ATTEMPTS.labels("device", "ambiguous_credentials").inc()
            raise AuthenticationError("Provide exactly one credential.")
        principal = await _authenticate_device(request, device_token)
    elif credentials is not None:
        try:
            claims = decode_access_token(credentials.credentials, settings)
        except TokenError:
            AUTHENTICATION_ATTEMPTS.labels("access", "invalid_token").inc()
            raise AuthenticationError("Invalid or expired access token.") from None
        async with session_factory(request)() as session:
            user = await UserRepository(session).get(claims.user_id)
            if user is None or not user.is_active or user.token_version != claims.token_version:
                AUTHENTICATION_ATTEMPTS.labels("access", "revoked_or_inactive").inc()
                raise AuthenticationError("Invalid or expired access token.")
            try:
                principal = await resolve_principal(session, user, requested)
            except FleetPulseError:
                assert requested is not None
                await _record_foreign_organization(session, user.id, requested)
                raise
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

    if (
        principal.user_id is None
        and requested is not None
        and requested.id != principal.organization_id
    ):
        # Services and devices act in one fixed organization.
        raise requested.refusal()

    bind_log_context(organization_id=principal.organization_id, user_id=principal.user_id)
    with (
        actor_scope(
            user_id=principal.user_id,
            label=principal.actor_label,
            email=principal.email,
        ),
        tenant_scope(principal.organization_id or NO_ORGANIZATION_ID),
    ):
        yield principal


CurrentPrincipalDep = Annotated[Principal, Depends(get_current_principal)]


def _requested_organization(request: Request, header: str | None) -> RequestedOrganization | None:
    """The organization named by the path or the header; they must not disagree."""
    raw_path = request.path_params.get("organization_id")
    selected: list[RequestedOrganization] = []
    for raw, in_path in ((raw_path, True), (header, False)):
        if raw is None:
            continue
        try:
            selected.append(RequestedOrganization(UUID(str(raw)), in_path))
        except ValueError:
            if in_path:
                # Left to the route's own validation (422).
                continue
            raise BadRequestError(f"{ORGANIZATION_HEADER} must be a UUID.") from None
    if len(selected) == 2 and selected[0].id != selected[1].id:
        raise BadRequestError(f"{ORGANIZATION_HEADER} does not match the organization in the path.")
    return selected[0] if selected else None


async def _record_foreign_organization(
    session: AsyncSession, user_id: UUID, requested: RequestedOrganization
) -> None:
    """A platform event: the probed organization's admins must not see who probed."""
    AuditService(session).record(
        AuditAction.AUTHZ_DENIED,
        resource_type="organization",
        resource_id=requested.id,
        outcome="denied",
        details={"reason": "not_a_member"},
        actor_user_id=user_id,
        actor_label=f"user:{user_id}",
    )
    await commit_session(session)


def client_address(request: Request) -> str:
    return request.client.host if request.client is not None else "unknown"


async def _authenticate_device(request: Request, raw_token: str) -> Principal:
    """Verify a device token; failures are rate limited across replicas."""
    limiter: FailureLimiter = request.app.state.device_auth_limiter
    parsed = parse_device_token(raw_token.strip())
    # Failures are counted per (key id, client address): the key id is public,
    # so keying on it alone would let anyone lock a real device out. The
    # 256-bit secret is not guessable; this budget bounds load and audit noise.
    address = client_address(request)
    limiter_key = f"key:{parsed.key_id}|addr:{address}" if parsed is not None else f"addr:{address}"
    retry_after = await limiter.retry_after(limiter_key)
    if retry_after is not None:
        AUTHENTICATION_ATTEMPTS.labels("device", "rate_limited").inc()
        raise RateLimitedError(
            "Too many failed device authentications. Try again later.",
            retry_after=retry_after,
        )
    if parsed is None:
        await limiter.record_failure(limiter_key)
        AUTHENTICATION_ATTEMPTS.labels("device", "malformed").inc()
        raise AuthenticationError(INVALID_DEVICE_CREDENTIAL)
    async with session_factory(request)() as session:
        try:
            principal = await DeviceCredentialService(session, app_settings(request)).authenticate(
                parsed
            )
        except AuthenticationError:
            await limiter.record_failure(limiter_key)
            AUTHENTICATION_ATTEMPTS.labels("device", "invalid_token").inc()
            raise
    AUTHENTICATION_ATTEMPTS.labels("device", "success").inc()
    return principal


def session_factory(request: Request) -> async_sessionmaker[AsyncSession]:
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
        _explain_missing_organization(principal, permission)
        await _record_denied(request, principal, permission.value)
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
        _explain_missing_organization(principal, *permissions)
        await _record_denied(request, principal, "|".join(item.value for item in permissions))
        raise AuthorizationError("You do not have permission to perform this action.")

    return dependency


def _explain_missing_organization(principal: Principal, *permissions: Permission) -> None:
    """Say so when the organization, not the role, is why a tenant permission is missing."""
    if all(permission in PLATFORM_ONLY_PERMISSIONS for permission in permissions):
        return
    if principal.organization_choice_required:
        raise OrganizationRequiredError(
            f"You belong to several organizations; name one in {ORGANIZATION_HEADER}."
        )
    if principal.organization_status is not OrganizationStatus.ACTIVE:
        raise OrganizationInactiveError(
            f"This organization is {principal.organization_status.value}."
        )


async def platform_scope(_principal: CurrentPrincipalDep) -> AsyncIterator[None]:
    """Lift the tenant filter for deployment-wide operations.

    For routers whose every endpoint requires a platform-only permission
    (users, organizations, replay, dead letters, retention).
    """
    with tenant_scope(None):
        yield


async def _record_denied(request: Request, principal: Principal, permission_key: str) -> None:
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
            organization_id=principal.organization_id,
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
