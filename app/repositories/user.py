"""Persistence queries for users and refresh sessions."""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.models.user import RefreshToken, User


class UserRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, user_id: UUID, *, for_update: bool = False) -> User | None:
        statement = select(User).where(User.id == user_id).options(selectinload(User.roles))
        if for_update:
            statement = statement.with_for_update().execution_options(populate_existing=True)
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def get_by_email(self, email: str) -> User | None:
        statement = select(User).where(User.email == email).options(selectinload(User.roles))
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def list_page(self, *, offset: int, limit: int) -> tuple[list[User], int]:
        total = await self._session.scalar(select(func.count()).select_from(User))
        rows = await self._session.execute(
            select(User)
            .options(selectinload(User.roles))
            .order_by(User.created_at.desc(), User.id)
            .offset(offset)
            .limit(limit)
        )
        return list(rows.scalars()), int(total or 0)

    async def count(self) -> int:
        return int(await self._session.scalar(select(func.count()).select_from(User)) or 0)

    def add(self, user: User) -> None:
        self._session.add(user)


class RefreshTokenRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_hash(
        self, token_hash: str, *, for_update: bool = False
    ) -> RefreshToken | None:
        statement = select(RefreshToken).where(RefreshToken.token_hash == token_hash)
        if for_update:
            # populate_existing: a row read earlier in this session (refresh
            # reads it unlocked to find the user) must be refreshed from the
            # locked read, or its pre-lock state would be acted upon.
            statement = statement.with_for_update().execution_options(populate_existing=True)
        return (await self._session.execute(statement)).scalar_one_or_none()

    def add(self, token: RefreshToken) -> None:
        self._session.add(token)

    async def revoke_all_for_user(self, user_id: UUID, *, now: datetime | None = None) -> int:
        """Revoke every still-active refresh session of one user."""
        revoked_at = now or datetime.now(UTC)
        rows = (
            await self._session.execute(
                select(RefreshToken)
                .where(
                    RefreshToken.user_id == user_id,
                    RefreshToken.revoked_at.is_(None),
                )
                .with_for_update()
            )
        ).scalars()
        count = 0
        for token in rows:
            token.revoked_at = revoked_at
            count += 1
        return count
