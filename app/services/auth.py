"""Authentication: login, registration, refresh rotation and logout."""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import (
    AuthenticationError,
    AuthorizationError,
    BadRequestError,
    ConflictError,
    RateLimitedError,
)
from app.models.user import RefreshToken, User, UserRole
from app.observability.metrics import AUTH_TOKEN_EVENTS, AUTHENTICATION_ATTEMPTS
from app.repositories.user import RefreshTokenRepository, UserRepository
from app.schemas.auth import LoginRequest, RegisterRequest, TokenPair
from app.security.email import normalize_email
from app.security.passwords import (
    DUMMY_PASSWORD_HASH,
    hash_password,
    password_needs_rehash,
    verify_password,
)
from app.security.permissions import Role
from app.security.rate_limit import FailureLimiter
from app.security.tokens import (
    create_access_token,
    hash_refresh_token,
    new_refresh_token,
    refresh_token_expiry,
)
from app.services.audit import AuditAction, AuditService
from app.services.transactions import commit_session, flush_session

GENERIC_LOGIN_ERROR = "Invalid email or password."
GENERIC_REFRESH_ERROR = "Refresh token is invalid or expired."


def validate_new_password(password: str, settings: Settings) -> None:
    """Enforce the configured password policy for every provisioning path."""
    if len(password) < settings.auth_password_min_length:
        raise BadRequestError(
            f"Password must be at least {settings.auth_password_min_length} characters long."
        )
    if len(password) > 128:
        raise BadRequestError("Password must be at most 128 characters long.")


class AuthService:
    def __init__(
        self,
        session: AsyncSession,
        settings: Settings,
        limiter: FailureLimiter,
    ) -> None:
        self._session = session
        self._settings = settings
        self._limiter = limiter
        self._users = UserRepository(session)
        self._refresh_tokens = RefreshTokenRepository(session)
        self._audit = AuditService(session)

    async def new_account(self, email: str, password: str) -> User:
        """Add an account without any platform role (no flush, no commit).

        Used where the account gets its rights from an organization membership
        created in the same transaction.
        """
        validate_new_password(password, self._settings)
        if await self._users.get_by_email(email) is not None:
            raise ConflictError("An account with this email already exists.")
        user = User(id=uuid4(), email=email, password_hash=hash_password(password), is_active=True)
        self._users.add(user)
        return user

    def issue_session(self, user: User) -> TokenPair:
        """Add a refresh session for a persisted user (no commit)."""
        AUTH_TOKEN_EVENTS.labels("access_issued").inc()
        AUTH_TOKEN_EVENTS.labels("refresh_issued").inc()
        return self._issue_session(user)

    def _issue_session(self, user: User) -> TokenPair:
        refresh = new_refresh_token()
        expires_at = refresh_token_expiry(self._settings)
        token_id = uuid4()
        self._refresh_tokens.add(
            RefreshToken(
                id=token_id,
                user_id=user.id,
                token_hash=hash_refresh_token(refresh),
                expires_at=expires_at,
            )
        )
        access, lifetime = create_access_token(user.id, user.token_version, self._settings)
        return TokenPair(
            access_token=access,
            refresh_token=refresh,
            expires_in=lifetime,
            refresh_expires_in=self._settings.auth_refresh_token_ttl_seconds,
        )

    async def _record_failure(
        self,
        action: str,
        *,
        operation: str,
        reason: str,
        actor_user_id: UUID | None = None,
    ) -> None:
        self._audit.record(
            action,
            resource_type="session",
            resource_id=actor_user_id,
            outcome="failure",
            details={"reason": reason},
            actor_user_id=actor_user_id,
        )
        AUTHENTICATION_ATTEMPTS.labels(operation, reason).inc()
        await commit_session(self._session)

    async def login(self, data: LoginRequest, *, client_key: str = "unknown") -> TokenPair:
        limiter_key = f"{client_key}|{data.email}"
        retry_after = await self._limiter.retry_after(limiter_key)
        if retry_after is not None:
            self._audit.record(
                AuditAction.LOGIN_FAILED,
                resource_type="session",
                outcome="denied",
                details={"reason": "rate_limited"},
            )
            AUTHENTICATION_ATTEMPTS.labels("login", "rate_limited").inc()
            await commit_session(self._session)
            raise RateLimitedError(
                "Too many failed login attempts. Try again later.",
                retry_after=retry_after,
            )

        user = await self._users.get_by_email(data.email)
        if user is None:
            # Keep the work factor similar to a real verification so unknown
            # accounts cannot be distinguished by response timing.
            verify_password(data.password, DUMMY_PASSWORD_HASH)
            await self._limiter.record_failure(limiter_key)
            await self._record_failure(
                AuditAction.LOGIN_FAILED,
                operation="login",
                reason="invalid_credentials",
            )
            raise AuthenticationError(GENERIC_LOGIN_ERROR)

        if not verify_password(data.password, user.password_hash):
            await self._limiter.record_failure(limiter_key)
            await self._record_failure(
                AuditAction.LOGIN_FAILED,
                operation="login",
                reason="invalid_credentials",
                actor_user_id=user.id,
            )
            raise AuthenticationError(GENERIC_LOGIN_ERROR)

        if not user.is_active:
            await self._limiter.record_failure(limiter_key)
            await self._record_failure(
                AuditAction.LOGIN_FAILED,
                operation="login",
                reason="inactive_user",
                actor_user_id=user.id,
            )
            raise AuthenticationError(GENERIC_LOGIN_ERROR)

        await self._limiter.reset(limiter_key)
        if password_needs_rehash(user.password_hash):
            user.password_hash = hash_password(data.password)
        user.last_login_at = datetime.now(UTC)

        pair = self._issue_session(user)
        self._audit.record(
            AuditAction.LOGIN,
            resource_type="session",
            resource_id=user.id,
            actor_user_id=user.id,
            actor_label=f"user:{user.id}",
            details={"roles": [role.value for role in user.role_names]},
        )
        AUTHENTICATION_ATTEMPTS.labels("login", "success").inc()
        AUTH_TOKEN_EVENTS.labels("access_issued").inc()
        AUTH_TOKEN_EVENTS.labels("refresh_issued").inc()
        await commit_session(self._session)
        return pair

    async def register(self, data: RegisterRequest) -> TokenPair:
        if not self._settings.auth_allow_public_registration:
            self._audit.record(
                AuditAction.USER_CREATE,
                resource_type="user",
                outcome="denied",
                details={"reason": "public_registration_disabled"},
            )
            await commit_session(self._session)
            raise AuthorizationError("Public registration is disabled.")
        validate_new_password(data.password, self._settings)
        email = normalize_email(data.email)
        if await self._users.get_by_email(email) is not None:
            await commit_session(self._session)
            raise ConflictError("An account with this email already exists.")

        user = User(
            id=uuid4(),
            email=email,
            password_hash=hash_password(data.password),
            is_active=True,
        )
        user.roles.append(UserRole(role=Role.VIEWER))
        self._users.add(user)
        # The audit row references this user as its actor, so the users row must
        # exist first; flush also turns a duplicate-email race into a 409.
        await flush_session(self._session)
        pair = self._issue_session(user)
        self._audit.record(
            AuditAction.USER_CREATE,
            resource_type="user",
            resource_id=user.id,
            actor_user_id=user.id,
            actor_label=f"user:{user.id}",
            details={"roles": [Role.VIEWER.value], "provisioning": "self_registration"},
        )
        AUTH_TOKEN_EVENTS.labels("access_issued").inc()
        AUTH_TOKEN_EVENTS.labels("refresh_issued").inc()
        await commit_session(self._session)
        return pair

    async def refresh(self, refresh_token: str) -> TokenPair:
        token_hash = hash_refresh_token(refresh_token)
        # Lock order everywhere: the users row first, then refresh_tokens rows
        # (deactivation, password change and logout do the same). The token is
        # first read without a lock only to find its user; it is then locked
        # and re-read, so its state is the one current under both locks.
        found = await self._refresh_tokens.get_by_hash(token_hash)
        user = await self._users.get(found.user_id, for_update=True) if found else None
        row = await self._refresh_tokens.get_by_hash(token_hash, for_update=True)
        if row is None:
            await self._record_failure(
                AuditAction.REFRESH_FAILED,
                operation="refresh",
                reason="unknown_token",
            )
            raise AuthenticationError(GENERIC_REFRESH_ERROR)

        now = datetime.now(UTC)
        if row.revoked_at is not None:
            # A revoked token presented again is replay: invalidate every
            # session of the user, including any already rotated successor.
            if user is not None:
                user.token_version += 1
                await self._refresh_tokens.revoke_all_for_user(user.id, now=now)
            self._audit.record(
                AuditAction.REFRESH_FAILED,
                resource_type="session",
                resource_id=row.user_id,
                outcome="denied",
                details={"reason": "replayed_token"},
            )
            AUTHENTICATION_ATTEMPTS.labels("refresh", "replay_rejected").inc()
            await commit_session(self._session)
            raise AuthenticationError(GENERIC_REFRESH_ERROR)

        if row.expires_at <= now:
            self._audit.record(
                AuditAction.REFRESH_FAILED,
                resource_type="session",
                resource_id=row.user_id,
                outcome="failure",
                details={"reason": "expired_token"},
            )
            AUTHENTICATION_ATTEMPTS.labels("refresh", "expired").inc()
            await commit_session(self._session)
            raise AuthenticationError(GENERIC_REFRESH_ERROR)

        if user is None or not user.is_active:
            await self._refresh_tokens.revoke_all_for_user(row.user_id, now=now)
            self._audit.record(
                AuditAction.REFRESH_FAILED,
                resource_type="session",
                resource_id=row.user_id,
                outcome="denied",
                details={"reason": "inactive_user"},
            )
            AUTHENTICATION_ATTEMPTS.labels("refresh", "inactive_user").inc()
            await commit_session(self._session)
            raise AuthenticationError(GENERIC_REFRESH_ERROR)

        refresh = new_refresh_token()
        successor_id = uuid4()
        row.revoked_at = now
        row.replaced_by_id = successor_id
        self._refresh_tokens.add(
            RefreshToken(
                id=successor_id,
                user_id=user.id,
                token_hash=hash_refresh_token(refresh),
                expires_at=refresh_token_expiry(self._settings),
            )
        )
        access, lifetime = create_access_token(user.id, user.token_version, self._settings)
        self._audit.record(
            AuditAction.REFRESH,
            resource_type="session",
            resource_id=user.id,
            actor_user_id=user.id,
            actor_label=f"user:{user.id}",
        )
        AUTHENTICATION_ATTEMPTS.labels("refresh", "success").inc()
        AUTH_TOKEN_EVENTS.labels("refresh_rotated").inc()
        await commit_session(self._session)
        return TokenPair(
            access_token=access,
            refresh_token=refresh,
            expires_in=lifetime,
            refresh_expires_in=self._settings.auth_refresh_token_ttl_seconds,
        )

    async def logout_session(self, refresh_token: str) -> None:
        """Log out the user whose live session ``refresh_token`` is.

        A token that is unknown, expired or already replaced ends nothing: only
        the holder of the current one may sign the user out.
        """
        row = await self._refresh_tokens.get_by_hash(hash_refresh_token(refresh_token))
        if row is None or row.revoked_at is not None or row.expires_at <= datetime.now(UTC):
            return
        await self.logout(row.user_id, refresh_token)

    async def logout(self, user_id: UUID, refresh_token: str | None) -> None:
        # Users row first, then refresh_tokens rows (see refresh()).
        user = await self._users.get(user_id, for_update=True)
        if user is None:
            raise AuthenticationError()
        now = datetime.now(UTC)
        if refresh_token:
            row = await self._refresh_tokens.get_by_hash(
                hash_refresh_token(refresh_token), for_update=True
            )
            if row is not None and row.user_id == user.id and row.revoked_at is None:
                row.revoked_at = now
        await self._refresh_tokens.revoke_all_for_user(user.id, now=now)
        user.token_version += 1
        self._audit.record(
            AuditAction.LOGOUT,
            resource_type="session",
            resource_id=user.id,
            actor_user_id=user.id,
            actor_label=f"user:{user.id}",
        )
        AUTH_TOKEN_EVENTS.labels("session_revoked").inc()
        await commit_session(self._session)
