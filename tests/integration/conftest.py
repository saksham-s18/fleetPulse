"""Shared fixtures for PostgreSQL integration tests."""

from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from uuid import UUID

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.dependencies import get_gps_publisher
from app.core.config import get_settings
from app.infrastructure.database import create_engine, create_session_factory
from app.main import create_app
from app.models import GpsTelemetry
from tests.gps_publisher_fakes import RecordingGpsEventPublisher


@pytest_asyncio.fixture
async def db_session_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Yield a session factory bound to the configured PostgreSQL database."""
    engine = create_engine(get_settings())
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


SeedRows = Callable[[Sequence[GpsTelemetry]], Awaitable[None]]


@pytest_asyncio.fixture
async def seed_rows(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[SeedRows]:
    """Insert telemetry rows and delete exactly those rows afterwards."""
    created: list[UUID] = []

    async def seed(rows: Sequence[GpsTelemetry]) -> None:
        async with db_session_factory() as session:
            session.add_all(rows)
            await session.commit()
        created.extend(row.event_id for row in rows)

    try:
        yield seed
    finally:
        if created:
            async with db_session_factory() as session:
                await session.execute(
                    delete(GpsTelemetry).where(GpsTelemetry.event_id.in_(created))
                )
                await session.commit()


@pytest.fixture
def gps_publisher() -> RecordingGpsEventPublisher:
    """Application-scoped publisher double recording delivered events."""
    return RecordingGpsEventPublisher()


@pytest.fixture
def client(gps_publisher: RecordingGpsEventPublisher) -> Iterator[TestClient]:
    """Return a client with application lifespan and a real database engine.

    Kafka is disabled for the suite (see ``tests/conftest.py``), so the GPS
    publisher dependency is overridden with an in-memory recorder: the API
    contract (202 after publication) stays testable without a broker.
    """
    app = create_app()
    app.dependency_overrides[get_gps_publisher] = lambda: gps_publisher
    try:
        with TestClient(app) as test_client:
            yield test_client
    finally:
        app.dependency_overrides.clear()
