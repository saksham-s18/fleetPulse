"""Integration tests for the durable GPS telemetry service (real PostgreSQL).

Run with a migrated database:

    docker compose up -d postgres
    alembic upgrade head
    pytest -m integration
"""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.infrastructure.database import create_engine, create_session_factory
from app.models import GpsTelemetry, Shipment, Vehicle
from app.models.enums import ShipmentStatus, VehicleStatus
from app.schemas.gps import GpsEvent, GpsTelemetryOutcome
from app.services.gps_telemetry import GpsTelemetryService, GpsTelemetryUnavailableError
from tests.integration.db_helpers import create_assignment_record

pytestmark = pytest.mark.integration


@pytest_asyncio.fixture
async def session_factory() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    """Yield one shared session factory bound to the configured database."""
    engine = create_engine(get_settings())
    factory = create_session_factory(engine)
    try:
        yield factory
    finally:
        await engine.dispose()


def unique(prefix: str) -> str:
    """Return a unique value so tests do not depend on an empty database."""
    return f"{prefix}-{uuid4().hex[:12]}"


async def create_vehicle(
    session_factory: async_sessionmaker[AsyncSession],
) -> UUID:
    async with session_factory() as session:
        vehicle = Vehicle(
            registration_number=unique("REG"),
            vehicle_type="van",
            status=VehicleStatus.ACTIVE,
            device_id=unique("DEV"),
        )
        session.add(vehicle)
        await session.commit()
        await session.refresh(vehicle)
        return vehicle.id


async def create_shipment(
    session_factory: async_sessionmaker[AsyncSession],
) -> UUID:
    async with session_factory() as session:
        shipment = Shipment(
            reference=unique("SHP"),
            origin={"city": "Berlin", "latitude": 52.52, "longitude": 13.405},
            destination={"city": "Hamburg", "latitude": 53.551, "longitude": 9.993},
            status=ShipmentStatus.CREATED,
            expected_delivery_at=datetime.now(UTC) + timedelta(hours=4),
        )
        session.add(shipment)
        await session.commit()
        await session.refresh(shipment)
        return shipment.id


def make_event(
    vehicle_id: UUID,
    *,
    event_id: UUID | None = None,
    shipment_id: UUID | None = None,
    speed_kmph: float = 48.125,
    recorded_at: datetime | None = None,
    schema_version: str = "1.0",
) -> GpsEvent:
    return GpsEvent(
        event_id=event_id or uuid4(),
        vehicle_id=vehicle_id,
        shipment_id=shipment_id,
        latitude=52.520008,
        longitude=13.404954,
        speed_kmph=speed_kmph,
        heading=359.9,
        recorded_at=recorded_at or datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
        schema_version=schema_version,
    )


async def load_row(
    session_factory: async_sessionmaker[AsyncSession],
    event_id: UUID,
) -> GpsTelemetry | None:
    async with session_factory() as session:
        return await session.get(GpsTelemetry, event_id)


async def count_rows(
    session_factory: async_sessionmaker[AsyncSession],
    event_id: UUID,
) -> int:
    async with session_factory() as session:
        result = await session.execute(
            select(func.count()).select_from(GpsTelemetry).where(GpsTelemetry.event_id == event_id)
        )
        return int(result.scalar_one())


@pytest.mark.asyncio
async def test_persist_inserts_commits_and_maps_contract_fields(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle(session_factory)
    recorded_at = datetime(2026, 11, 27, 10, 30, 15, 123456, tzinfo=UTC)
    # A non-default version proves the value is mapped from the event rather
    # than coming from the column's server-side default.
    event = make_event(vehicle_id, recorded_at=recorded_at, schema_version="2.1")
    service = GpsTelemetryService(session_factory)

    outcome = await service.persist(event)

    assert outcome is GpsTelemetryOutcome.INSERTED
    # The row is visible from a *separate* session, proving the commit happened
    # before persist() returned.
    row = await load_row(session_factory, event.event_id)
    assert row is not None
    assert row.vehicle_id == vehicle_id
    assert row.shipment_id is None
    assert row.latitude == pytest.approx(event.latitude)
    assert row.longitude == pytest.approx(event.longitude)
    # speed_kmph (contract) maps explicitly onto speed_kmh (column).
    assert row.speed_kmh == pytest.approx(event.speed_kmph)
    assert row.heading == pytest.approx(event.heading or 0.0)
    assert row.recorded_at == recorded_at
    assert row.recorded_at.tzinfo is not None
    assert row.received_at.tzinfo is not None
    assert row.schema_version == "2.1"


@pytest.mark.asyncio
async def test_duplicate_event_does_not_insert_or_modify_the_row(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle(session_factory)
    event = make_event(vehicle_id, speed_kmph=10.0)
    service = GpsTelemetryService(session_factory)

    first = await service.persist(event)
    duplicate = make_event(
        vehicle_id,
        event_id=event.event_id,
        speed_kmph=99.0,
        # Deliberately different from the original, and in the past: the
        # event-time constraint rejects future-dated rows even on conflict.
        recorded_at=datetime(2001, 1, 1, 0, 0, tzinfo=UTC),
    )
    second = await service.persist(duplicate)

    assert first is GpsTelemetryOutcome.INSERTED
    assert second is GpsTelemetryOutcome.DUPLICATE
    assert await count_rows(session_factory, event.event_id) == 1
    row = await load_row(session_factory, event.event_id)
    assert row is not None
    assert row.speed_kmh == pytest.approx(10.0)
    assert row.recorded_at == event.recorded_at


@pytest.mark.asyncio
async def test_shipment_reference_is_persisted_when_present(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle(session_factory)
    shipment_id = await create_shipment(session_factory)
    event = make_event(vehicle_id, shipment_id=shipment_id)
    await create_assignment_record(
        session_factory, vehicle_id, shipment_id, around=event.recorded_at
    )
    service = GpsTelemetryService(session_factory)

    outcome = await service.persist(event)

    assert outcome is GpsTelemetryOutcome.INSERTED
    row = await load_row(session_factory, event.event_id)
    assert row is not None
    assert row.shipment_id == shipment_id


@pytest.mark.asyncio
async def test_missing_vehicle_is_a_retryable_failure_without_a_row(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    event = make_event(uuid4())
    service = GpsTelemetryService(session_factory)

    with pytest.raises(GpsTelemetryUnavailableError):
        await service.persist(event)

    assert await count_rows(session_factory, event.event_id) == 0


@pytest.mark.asyncio
async def test_service_remains_usable_after_a_failed_insert(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle(session_factory)
    service = GpsTelemetryService(session_factory)
    failed = make_event(uuid4())

    with pytest.raises(GpsTelemetryUnavailableError):
        await service.persist(failed)

    event = make_event(vehicle_id)
    outcome = await service.persist(event)

    assert outcome is GpsTelemetryOutcome.INSERTED
    assert await count_rows(session_factory, event.event_id) == 1
