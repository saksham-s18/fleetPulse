"""Vehicle inactivity monitoring against real PostgreSQL.

Every monitor is scoped to the test's own vehicles (``vehicle_scope``), so stale
vehicles in a shared development database are neither alerted nor asserted on.
"""

import asyncio
from datetime import UTC, datetime
from typing import cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Driver, Vehicle, VehicleAssignment
from app.models.enums import AlertSeverity, AlertStatus, AlertType, VehicleStatus
from app.repositories.alert import SYSTEM_ACTOR
from app.schemas.alert import AlertAction
from app.services.alert import AlertService
from app.services.inactivity_monitor import InactivityMonitor
from tests.integration.geo_support import GeoTracker

pytestmark = pytest.mark.integration

THRESHOLD = 600  # seconds
POINT = (-50.0, 10.0)


def monitor_for(
    factory: async_sessionmaker[AsyncSession], *vehicles: UUID, batch_size: int = 500
) -> InactivityMonitor:
    return InactivityMonitor(
        factory, threshold_seconds=THRESHOLD, batch_size=batch_size, vehicle_scope=list(vehicles)
    )


@pytest.mark.asyncio
async def test_a_silent_vehicle_raises_one_alert_per_episode(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 120)
    monitor = monitor_for(db_session_factory, vehicle_id)

    first = await monitor.run_cycle()
    second = await monitor.run_cycle()
    third = await monitor.run_cycle()

    assert (first.inactive_vehicles, first.alerts_created) == (1, 1)
    assert (second.inactive_vehicles, second.alerts_created) == (1, 0)
    assert third.alerts_created == 0
    (alert,) = await geo.alerts(vehicle_id)
    assert alert.type is AlertType.VEHICLE_INACTIVE
    assert alert.severity is AlertSeverity.WARNING and alert.status is AlertStatus.OPEN
    assert alert.details["threshold_seconds"] == THRESHOLD
    assert alert.details["silent_for_seconds"] >= THRESHOLD + 100
    assert "last_seen_at" in alert.details and alert.shipment_id is None


@pytest.mark.asyncio
async def test_concurrent_monitors_create_exactly_one_alert(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 60)

    results = await asyncio.gather(
        *(monitor_for(db_session_factory, vehicle_id).run_cycle() for _ in range(6))
    )

    assert sum(result.alerts_created for result in results) == 1
    assert len(await geo.alerts(vehicle_id)) == 1


@pytest.mark.asyncio
async def test_only_silent_active_vehicles_that_have_reported_are_alerted(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    recent, silent, never, maintenance = [await geo.vehicle() for _ in range(4)]
    await geo.telemetry(recent, POINT, seconds=0, received_ago=THRESHOLD - 300)
    await geo.telemetry(silent, POINT, seconds=0, received_ago=THRESHOLD + 300)
    await geo.telemetry(maintenance, POINT, seconds=0, received_ago=THRESHOLD + 300)
    async with db_session_factory() as session:
        vehicle = await session.get(Vehicle, maintenance)
        assert vehicle is not None
        vehicle.status = VehicleStatus.MAINTENANCE
        await session.commit()

    await monitor_for(db_session_factory, recent, silent, never, maintenance).run_cycle()

    assert len(await geo.alerts(silent)) == 1
    assert await geo.alerts(recent) == []
    assert await geo.alerts(never) == []  # never reported: not inactive, just not started
    assert await geo.alerts(maintenance) == []


@pytest.mark.asyncio
async def test_the_alert_is_resolved_when_the_vehicle_reports_again_and_a_new_silence_re_alerts(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    ping = await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 120)
    monitor = monitor_for(db_session_factory, vehicle_id)
    await monitor.run_cycle()

    await geo.set_received_ago(ping, 5)  # the vehicle reports again
    back = await monitor.run_cycle()

    assert back.alerts_resolved == 1 and back.alerts_created == 0
    (alert,) = await geo.alerts(vehicle_id)
    assert alert.status is AlertStatus.RESOLVED
    assert alert.resolved_by == SYSTEM_ACTOR and "reported again" in (alert.resolution_note or "")

    await geo.set_received_ago(ping, THRESHOLD + 900)  # ...and then falls silent again
    await monitor.run_cycle()
    alerts = await geo.alerts(vehicle_id)
    assert sorted(a.status.value for a in alerts) == ["open", "resolved"]  # a *new* episode


@pytest.mark.asyncio
async def test_manual_resolution_is_not_undone_for_the_same_silence(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 120)
    monitor = monitor_for(db_session_factory, vehicle_id)
    await monitor.run_cycle()
    (alert,) = await geo.alerts(vehicle_id)
    async with db_session_factory() as session:
        await AlertService(session).resolve(alert.id, AlertAction(actor="dispatcher", note="known"))

    again = await monitor.run_cycle()

    assert again.alerts_created == 0  # same episode: the dedupe key already exists
    assert [a.status for a in await geo.alerts(vehicle_id)] == [AlertStatus.RESOLVED]


@pytest.mark.asyncio
async def test_a_vehicle_that_leaves_service_has_its_alert_resolved(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 120)
    monitor = monitor_for(db_session_factory, vehicle_id)
    await monitor.run_cycle()
    async with db_session_factory() as session:
        vehicle = await session.get(Vehicle, vehicle_id)
        assert vehicle is not None
        vehicle.status = VehicleStatus.INACTIVE
        await session.commit()

    result = await monitor.run_cycle()

    assert result.alerts_resolved == 1
    (alert,) = await geo.alerts(vehicle_id)
    assert alert.status is AlertStatus.RESOLVED and "no longer active" in (
        alert.resolution_note or ""
    )


@pytest.mark.asyncio
async def test_many_vehicles_are_processed_in_batches(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicles = [await geo.vehicle() for _ in range(7)]
    for vehicle_id in vehicles:
        await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 60)

    result = await monitor_for(db_session_factory, *vehicles, batch_size=2).run_cycle()

    assert result.alerts_created == 7
    for vehicle_id in vehicles:
        assert len(await geo.alerts(vehicle_id)) == 1


@pytest.mark.asyncio
async def test_the_alert_carries_the_active_shipment_of_the_vehicle(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle_id = await geo.vehicle()
    shipment_id = await geo.shipment(POINT, (-50.5, 10.5))
    await geo.telemetry(vehicle_id, POINT, seconds=0, received_ago=THRESHOLD + 120)
    async with db_session_factory() as session:
        driver = Driver(full_name="Test Driver", license_number=f"LIC-{uuid4().hex[:10]}")
        session.add(driver)
        await session.flush()
        session.add(
            VehicleAssignment(
                vehicle_id=vehicle_id,
                driver_id=driver.id,
                shipment_id=shipment_id,
                assigned_at=datetime.now(UTC),
            )
        )
        await session.commit()
        driver_id = driver.id

    try:
        await monitor_for(db_session_factory, vehicle_id).run_cycle()
        (alert,) = await geo.alerts(vehicle_id)
        assert alert.shipment_id == shipment_id
    finally:
        async with db_session_factory() as session:
            await session.execute(
                delete(VehicleAssignment).where(VehicleAssignment.vehicle_id == vehicle_id)
            )
            await session.execute(delete(Driver).where(Driver.id == driver_id))
            await session.commit()


def test_invalid_monitor_settings_are_rejected() -> None:
    factory = cast(async_sessionmaker[AsyncSession], None)  # never used: validation fails first
    with pytest.raises(ValueError, match="threshold_seconds"):
        InactivityMonitor(factory, threshold_seconds=0)
    with pytest.raises(ValueError, match="batch_size"):
        InactivityMonitor(factory, threshold_seconds=60, batch_size=0)
