"""Database helpers shared by the Kafka worker integration tests."""

from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Driver, GpsTelemetry, Shipment, Vehicle, VehicleAssignment
from app.models.enums import DriverStatus, ShipmentStatus, VehicleStatus

SeedRows = Callable[[Sequence[GpsTelemetry]], Awaitable[None]]


def unique(prefix: str) -> str:
    """Return a unique value so tests do not depend on an empty database."""
    return f"{prefix}-{uuid4().hex[:12]}"


async def create_vehicle_record(
    session_factory: async_sessionmaker[AsyncSession],
) -> UUID:
    """Insert and commit an active vehicle, returning its id."""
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


async def create_shipment_record(
    session_factory: async_sessionmaker[AsyncSession],
) -> UUID:
    """Insert and commit a shipment, returning its id."""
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


async def telemetry_count(
    session_factory: async_sessionmaker[AsyncSession],
    event_id: UUID,
) -> int:
    """Count durable rows for one event id."""
    async with session_factory() as session:
        result = await session.execute(
            select(func.count()).select_from(GpsTelemetry).where(GpsTelemetry.event_id == event_id)
        )
        return int(result.scalar_one())


async def telemetry_row(
    session_factory: async_sessionmaker[AsyncSession],
    event_id: UUID,
) -> GpsTelemetry | None:
    """Load one durable telemetry row, or ``None``."""
    async with session_factory() as session:
        return await session.get(GpsTelemetry, event_id)


def ordered_event_ids(count: int) -> list[UUID]:
    """Return unique UUIDs whose numeric ordering matches list order."""
    base = uuid4().int & ~0xFFFF
    return [UUID(int=base + offset) for offset in range(count)]


def make_telemetry_row(
    vehicle_id: UUID,
    *,
    event_id: UUID,
    recorded_at: datetime,
    shipment_id: UUID | None = None,
    latitude: float = 52.520008,
    longitude: float = 13.404954,
) -> GpsTelemetry:
    """Build one telemetry row without inserting it."""
    return GpsTelemetry(
        event_id=event_id,
        vehicle_id=vehicle_id,
        shipment_id=shipment_id,
        latitude=latitude,
        longitude=longitude,
        speed_kmh=42.5,
        heading=90.0,
        recorded_at=recorded_at,
        schema_version="1.0",
    )


async def create_assignment_record(
    session_factory: async_sessionmaker[AsyncSession],
    vehicle_id: UUID,
    shipment_id: UUID,
    *,
    around: datetime,
) -> None:
    """An ended assignment of the vehicle to the shipment, from a day before to a day after."""
    async with session_factory() as session:
        driver = Driver(
            full_name="Test Driver", license_number=unique("LIC"), status=DriverStatus.ACTIVE
        )
        session.add(driver)
        await session.flush()
        session.add(
            VehicleAssignment(
                vehicle_id=vehicle_id,
                driver_id=driver.id,
                shipment_id=shipment_id,
                assigned_at=around - timedelta(days=1),
                ended_at=around + timedelta(days=1),
            )
        )
        await session.commit()
