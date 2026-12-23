"""Shared fixtures for PostgreSQL integration tests."""

from collections.abc import AsyncIterator, Iterator, Sequence
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from redis.asyncio import Redis
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.dependencies import get_gps_publisher
from app.core.config import Settings, get_settings
from app.infrastructure.database import create_engine, create_session_factory, get_db_session
from app.infrastructure.redis import create_redis_client, ensure_redis_ready
from app.main import create_app
from app.models import GpsTelemetry, ReplayJob
from app.models.enums import ReplayJobStatus
from app.repositories.live_location import LiveLocationRepository
from app.schemas.live_location import LiveLocationWrite, LocationUpdateOutcome
from tests.gps_publisher_fakes import RecordingGpsEventPublisher
from tests.integration.db_helpers import SeedRows
from tests.integration.geo_support import GeoTracker
from tests.integration.intelligence_support import IntelTracker
from tests.integration.replay_support import ApplyProbe, JobTracker
from tests.integration.tenancy_support import TenancyHarness, tenancy_harness


@pytest_asyncio.fixture
async def db_session_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Yield a session factory bound to the configured PostgreSQL database."""
    engine = create_engine(get_settings())
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


@pytest_asyncio.fixture
async def redis_client() -> AsyncIterator[Redis]:
    """A real Redis client; the test fails if Redis is unreachable."""
    client = create_redis_client(get_settings())
    await ensure_redis_ready(client)
    try:
        yield client
    finally:
        await client.aclose()


@pytest_asyncio.fixture
async def namespace(redis_client: Redis) -> AsyncIterator[str]:
    """An isolated Redis key prefix, deleted (all namespaces) afterwards."""
    prefix = f"fleetpulse-test-{uuid4().hex[:12]}"
    try:
        yield prefix
    finally:
        keys = [key async for key in redis_client.scan_iter(match=f"{prefix}:*")]
        if keys:
            await redis_client.delete(*keys)


@pytest.fixture
def replay_settings(namespace: str) -> Settings:
    return get_settings().model_copy(update={"redis_key_prefix": namespace})


@pytest.fixture
def live_repository(redis_client: Redis, namespace: str) -> LiveLocationRepository:
    """A repository that follows the active projection of the test prefix."""
    return LiveLocationRepository(redis_client, prefix=namespace)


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
def apply_probe(monkeypatch: pytest.MonkeyPatch) -> ApplyProbe:
    probe = ApplyProbe()
    real_apply = LiveLocationRepository.apply

    async def observed(
        repository: LiveLocationRepository, write: LiveLocationWrite
    ) -> LocationUpdateOutcome:
        probe.calls.append((repository.namespace, write.event_id))
        if probe.hook is not None:
            await probe.hook(repository, write)
        return await real_apply(repository, write)

    monkeypatch.setattr(LiveLocationRepository, "apply", observed)
    return probe


@pytest_asyncio.fixture
async def jobs(db_session_factory: async_sessionmaker[AsyncSession]) -> AsyncIterator[JobTracker]:
    """Create jobs and delete exactly those afterwards.

    Runners claim *any* runnable job, so the test database must not contain
    foreign queued/running jobs; fail loudly instead of running one.
    """
    async with db_session_factory() as session:
        active = await session.scalar(
            select(func.count())
            .select_from(ReplayJob)
            .where(ReplayJob.status.in_([ReplayJobStatus.QUEUED, ReplayJobStatus.RUNNING]))
        )
    if active:
        pytest.fail(f"{active} queued/running replay job(s) already exist in the test database")
    tracker = JobTracker(db_session_factory)
    try:
        yield tracker
    finally:
        if tracker.created:
            async with db_session_factory() as session:
                await session.execute(delete(ReplayJob).where(ReplayJob.id.in_(tracker.created)))
                await session.commit()


@pytest_asyncio.fixture
async def geo(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[GeoTracker]:
    """Create vehicles/geofences for a test and delete their alerts and geofences afterwards."""
    tracker = GeoTracker(db_session_factory)
    try:
        yield tracker
    finally:
        await tracker.cleanup()


@pytest_asyncio.fixture
async def intel(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[IntelTracker]:
    """Create intelligence test data and delete it (and everything derived) afterwards."""
    tracker = IntelTracker(db_session_factory)
    try:
        yield tracker
    finally:
        await tracker.cleanup()


@pytest_asyncio.fixture
async def async_api(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[httpx.AsyncClient]:
    """An async HTTP client onto the real application backed by the real database.

    ``ASGITransport`` does not run the lifespan, so the session dependency is
    pointed at the test's own session factory.
    """
    app = create_app()

    async def session_override() -> AsyncIterator[AsyncSession]:
        async with db_session_factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = session_override
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        yield client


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


@pytest_asyncio.fixture
async def tenants(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[TenancyHarness]:
    """The authenticated application plus helpers to create organizations and members."""
    async for harness in tenancy_harness(db_session_factory):
        yield harness
