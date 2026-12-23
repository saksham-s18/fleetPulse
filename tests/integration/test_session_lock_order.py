"""Lock ordering between refresh-token rotation and user administration.

Refresh rotation and every path that revokes a user's sessions (admin
deactivation, password change, logout) lock the same two kinds of rows: the
``users`` row and that user's ``refresh_tokens`` rows. They must take them in
one order (user first, then tokens). With opposite orders a refresh racing a
deactivation deadlocks; PostgreSQL aborts one transaction and the client sees
a 500.

The race is staged deterministically: a third session holds the user row, the
deactivation queues on it first and the refresh second, and each step waits on
an observable lock condition in ``pg_locks`` (never on a timed sleep). With
the inverted order the refresh holds its token row while it queues, so
releasing the user row hands it to the deactivation, which then needs that
token row: a guaranteed deadlock.
"""

import asyncio
from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import delete, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.core.exceptions import AuthenticationError
from app.models import AuditEvent, RefreshToken, User, UserRole
from app.schemas.auth import LoginRequest
from app.schemas.user import UserUpdate
from app.security.passwords import hash_password
from app.security.permissions import Role
from app.security.rate_limit import LoginRateLimiter
from app.services.auth import AuthService
from app.services.users import UserService

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

PASSWORD = "lock-order-Passw0rd!"


@pytest_asyncio.fixture
async def account(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[tuple[UUID, str]]:
    email = f"lockorder-{uuid4().hex[:10]}@example.test"
    user_id = uuid4()
    async with db_session_factory() as session:
        user = User(id=user_id, email=email, password_hash=hash_password(PASSWORD), is_active=True)
        user.roles.append(UserRole(role=Role.VIEWER))
        session.add(user)
        await session.commit()
    try:
        yield user_id, email
    finally:
        async with db_session_factory() as session:
            await session.execute(delete(AuditEvent).where(AuditEvent.resource_id == str(user_id)))
            await session.execute(delete(AuditEvent).where(AuditEvent.actor_user_id == user_id))
            await session.execute(delete(RefreshToken).where(RefreshToken.user_id == user_id))
            await session.execute(delete(User).where(User.id == user_id))
            await session.commit()


def _auth(session: AsyncSession) -> AuthService:
    limiter = LoginRateLimiter(attempts=100, window_seconds=60, enabled=False)
    return AuthService(session, get_settings(), limiter)


async def _waiting_lock_requests(observer: AsyncSession) -> int:
    result = await observer.execute(
        text(
            "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
            "WHERE NOT l.granted AND a.datname = current_database()"
        )
    )
    count = int(result.scalar_one())
    # pg_stat_activity is a per-transaction snapshot: end the transaction so
    # the next poll sees backends that connected after this one.
    await observer.rollback()
    return count


async def _until_waiting(observer: AsyncSession, count: int) -> None:
    """Wait until ``count`` lock requests are queued (bounded, not a timed sleep)."""
    for _ in range(500):
        if await _waiting_lock_requests(observer) >= count:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"expected {count} waiting lock requests")


async def test_refresh_racing_a_deactivation_cannot_deadlock(
    db_session_factory: async_sessionmaker[AsyncSession], account: tuple[UUID, str]
) -> None:
    user_id, email = account
    async with db_session_factory() as session:
        pair = await _auth(session).login(LoginRequest(email=email, password=PASSWORD))

    async with (
        db_session_factory() as holder,
        db_session_factory() as observer,
        db_session_factory() as admin_session,
        db_session_factory() as refresh_session,
    ):
        # 1. A third transaction holds the user row.
        await holder.execute(select(User.id).where(User.id == user_id).with_for_update())

        # 2. The admin deactivation queues on the user row first...
        deactivate = asyncio.create_task(
            UserService(admin_session, get_settings()).update(user_id, UserUpdate(is_active=False))
        )
        await _until_waiting(observer, 1)
        # 3. ...then the refresh queues behind it.
        refresh = asyncio.create_task(_auth(refresh_session).refresh(pair.refresh_token))
        await _until_waiting(observer, 2)

        # 4. Release: the deactivation gets the user row first.
        await holder.rollback()
        results = await asyncio.wait_for(
            asyncio.gather(deactivate, refresh, return_exceptions=True), timeout=30
        )

    deactivated, refreshed = results
    # Neither transaction was aborted as a deadlock victim.
    assert not isinstance(deactivated, BaseException), repr(deactivated)
    assert deactivated.is_active is False
    # The refresh ran after the deactivation revoked every session: refused.
    assert isinstance(refreshed, AuthenticationError), repr(refreshed)

    async with db_session_factory() as session:
        user = await session.get(User, user_id)
        assert user is not None and user.is_active is False
        live = await session.scalar(
            select(RefreshToken.id).where(
                RefreshToken.user_id == user_id, RefreshToken.revoked_at.is_(None)
            )
        )
        assert live is None  # no session survived the deactivation


async def test_logout_racing_a_refresh_cannot_deadlock(
    db_session_factory: async_sessionmaker[AsyncSession], account: tuple[UUID, str]
) -> None:
    user_id, email = account
    async with db_session_factory() as session:
        pair = await _auth(session).login(LoginRequest(email=email, password=PASSWORD))

    async with (
        db_session_factory() as holder,
        db_session_factory() as observer,
        db_session_factory() as logout_session,
        db_session_factory() as refresh_session,
    ):
        await holder.execute(select(User.id).where(User.id == user_id).with_for_update())
        logout = asyncio.create_task(_auth(logout_session).logout(user_id, pair.refresh_token))
        await _until_waiting(observer, 1)
        refresh = asyncio.create_task(_auth(refresh_session).refresh(pair.refresh_token))
        await _until_waiting(observer, 2)
        await holder.rollback()
        results = await asyncio.wait_for(
            asyncio.gather(logout, refresh, return_exceptions=True), timeout=30
        )

    logged_out, refreshed = results
    assert not isinstance(logged_out, BaseException), repr(logged_out)
    assert isinstance(refreshed, AuthenticationError), repr(refreshed)
