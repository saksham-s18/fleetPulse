"""Administrator-controlled user provisioning and role management."""

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import ConflictError, NotFoundError
from app.models.user import User, UserRole
from app.repositories.user import RefreshTokenRepository, UserRepository
from app.schemas.common import Page
from app.schemas.user import UserCreate, UserRead, UserUpdate
from app.security.passwords import hash_password
from app.security.permissions import Role
from app.services.audit import AuditAction, AuditService
from app.services.auth import validate_new_password
from app.services.pagination import build_page
from app.services.transactions import commit_session


class UserService:
    def __init__(self, session: AsyncSession, settings: Settings) -> None:
        self._session = session
        self._settings = settings
        self._users = UserRepository(session)
        self._refresh_tokens = RefreshTokenRepository(session)
        self._audit = AuditService(session)

    async def create(self, data: UserCreate) -> UserRead:
        validate_new_password(data.password, self._settings)
        if await self._users.get_by_email(data.email) is not None:
            raise ConflictError("An account with this email already exists.")
        user = User(
            id=uuid4(),
            email=data.email,
            password_hash=hash_password(data.password),
            is_active=True,
        )
        for role in sorted(set(data.roles), key=str):
            user.roles.append(UserRole(role=role))
        self._users.add(user)
        self._audit.record(
            AuditAction.USER_CREATE,
            resource_type="user",
            resource_id=user.id,
            details={"roles": [role.value for role in user.role_names]},
        )
        await commit_session(self._session)
        await self._session.refresh(user)
        return UserRead.from_user(user)

    async def get(self, user_id: UUID) -> UserRead:
        user = await self._users.get(user_id)
        if user is None:
            raise NotFoundError("User not found.")
        return UserRead.from_user(user)

    async def list(self, *, page: int, page_size: int) -> Page[UserRead]:
        users, total = await self._users.list_page(offset=(page - 1) * page_size, limit=page_size)
        return build_page([UserRead.from_user(user) for user in users], total, page, page_size)

    async def update(self, user_id: UUID, data: UserUpdate) -> UserRead:
        user = await self._users.get(user_id, for_update=True)
        if user is None:
            raise NotFoundError("User not found.")

        changes = data.model_dump(exclude_unset=True)
        if not changes:
            raise ConflictError("No fields were provided for update.")

        deactivated = False
        desired_roles: list[Role] | None = None
        if data.is_active is not None and data.is_active != user.is_active:
            user.is_active = data.is_active
            if not data.is_active:
                deactivated = True
                user.token_version += 1
                await self._refresh_tokens.revoke_all_for_user(user.id, now=datetime.now(UTC))
            else:
                user.token_version += 1

        if data.roles is not None:
            desired_roles = sorted(set(data.roles), key=str)
            user.roles.clear()
            for role in desired_roles:
                user.roles.append(UserRole(role=role))

        if data.password is not None:
            validate_new_password(data.password, self._settings)
            user.password_hash = hash_password(data.password)
            user.token_version += 1
            await self._refresh_tokens.revoke_all_for_user(user.id, now=datetime.now(UTC))

        self._audit.record(
            AuditAction.USER_DEACTIVATE if deactivated else AuditAction.USER_UPDATE,
            resource_type="user",
            resource_id=user.id,
            details={
                "roles": (
                    [role.value for role in desired_roles] if desired_roles is not None else None
                ),
                "is_active": user.is_active,
                "password_reset": data.password is not None,
            },
        )
        await commit_session(self._session)
        await self._session.refresh(user)
        return UserRead.from_user(user)
