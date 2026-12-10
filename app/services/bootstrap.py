"""Startup provisioning of the first administrator.

Bootstrap never overwrites existing accounts and only runs while the users
table is empty, so it is safe to leave configured across restarts. It is an
explicit opt-in: applications without bootstrap credentials still require an
operator to provision the first user out of band.
"""

import logging

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.models.user import User, UserRole
from app.repositories.user import UserRepository
from app.security.passwords import hash_password
from app.security.permissions import Role
from app.services.audit import AuditAction, AuditService
from app.services.transactions import commit_session

logger = logging.getLogger(__name__)


async def bootstrap_administrator(
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    email = settings.auth_bootstrap_admin_email
    password = settings.auth_bootstrap_admin_password
    if email is None or password is None:
        return

    async with session_factory() as session:
        users = UserRepository(session)
        if await users.count() > 0:
            return
        user = User(
            email=email,
            password_hash=hash_password(password.get_secret_value()),
            is_active=True,
        )
        user.roles.append(UserRole(role=Role.FLEET_ADMIN))
        users.add(user)
        await session.flush()
        AuditService(session).record(
            AuditAction.USER_CREATE,
            resource_type="user",
            resource_id=user.id,
            actor_label="system:bootstrap",
            details={"roles": [Role.FLEET_ADMIN.value], "provisioning": "bootstrap"},
        )
        await commit_session(session)
        logger.info("Bootstrap administrator provisioned")
