"""Conditions that arise by themselves: found once, per occurrence, per tenant."""

from __future__ import annotations

import asyncio
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import select

from app.models import (
    AuditEvent,
    DeviceCredential,
    Driver,
    GpsTelemetry,
    IntelligenceEvent,
    Organization,
)
from app.models.enums import DriverStatus, OrganizationStatus, VehicleStatus
from app.models.fleet import Device, MaintenanceRecord
from app.models.vehicle import Vehicle
from app.security.permissions import OrganizationRole
from app.services.inactivity_monitor import InactivityMonitor
from app.services.notifications.conditions import ConditionSweeper
from tests.integration.notification_support import Fleet, build_fleet
from tests.integration.tenancy_support import TenancyHarness, created, driver_body

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER, MANAGER = OrganizationRole.OWNER, OrganizationRole.FLEET_MANAGER


@pytest_asyncio.fixture
async def fleet(tenants: TenancyHarness) -> Fleet:
    return await build_fleet(tenants, (OWNER, MANAGER))


def sweeper(fleet: Fleet) -> ConditionSweeper:
    return ConditionSweeper(fleet.tenants.factory, fleet.settings)


async def recorded(fleet: Fleet) -> Counter[str]:
    async with fleet.tenants.factory() as session:
        return Counter(
            await session.scalars(
                select(IntelligenceEvent.event_type).where(
                    IntelligenceEvent.organization_id == fleet.organization_id
                )
            )
        )


async def schedule(fleet: Fleet, when: datetime) -> UUID:
    record = await created(
        await fleet[OWNER].post(
            f"/vehicles/{fleet.vehicle['id']}/maintenance",
            {
                "kind": "inspection",
                "title": "Brake inspection",
                "scheduled_for": when.isoformat(),
            },
        )
    )
    return UUID(record["id"])


# ---------------------------------------------------------------- maintenance
async def test_maintenance_is_announced_when_due_and_again_when_overdue(fleet: Fleet) -> None:
    now = datetime.now(UTC)
    soon = await schedule(fleet, now + timedelta(days=2))
    await schedule(fleet, now + timedelta(days=20))
    sweep = sweeper(fleet)
    assert await sweep.sweep(fleet.organization_id) == 1
    assert await sweep.sweep(fleet.organization_id) == 0
    assert await recorded(fleet) == {"maintenance.due": 1}

    # Time passes. (The new date is another occurrence of this record.)
    await fleet.change(
        MaintenanceRecord,
        MaintenanceRecord.id == soon,
        scheduled_for=now - timedelta(minutes=5),
    )
    assert await sweep.sweep(fleet.organization_id) == 1
    assert await recorded(fleet) == {"maintenance.due": 1, "maintenance.overdue": 1}

    await fleet.dispatch()
    titles = {row.title for row in await fleet.notifications(fleet[MANAGER])}
    registration = fleet.vehicle["registration_number"]
    assert titles == {
        f"Maintenance of {registration} is due soon",
        f"Maintenance of {registration} is overdue",
    }


async def test_rescheduled_maintenance_is_announced_for_its_new_date(fleet: Fleet) -> None:
    now = datetime.now(UTC)
    record = await schedule(fleet, now + timedelta(days=1))
    sweep = sweeper(fleet)
    await sweep.sweep(fleet.organization_id)
    await fleet.change(
        MaintenanceRecord,
        MaintenanceRecord.id == record,
        scheduled_for=now + timedelta(days=2),
    )
    assert await sweep.sweep(fleet.organization_id) == 1


async def test_started_and_ancient_maintenance_is_not_announced(fleet: Fleet) -> None:
    now = datetime.now(UTC)
    started = await schedule(fleet, now + timedelta(days=1))
    assert (await fleet[OWNER].post(f"/maintenance/{started}/start")).status_code == 200
    ancient = await schedule(fleet, now + timedelta(days=1))
    await fleet.change(
        MaintenanceRecord,
        MaintenanceRecord.id == ancient,
        scheduled_for=now - timedelta(days=90),
    )
    assert await sweeper(fleet).sweep(fleet.organization_id) == 0


# -------------------------------------------------------------------- licences
async def test_licences_are_announced_when_expiring_and_when_expired(fleet: Fleet) -> None:
    today = datetime.now(UTC).date()
    ids = []
    for days in (10, 200, -2, -400):
        body = driver_body(license_expires_on=(today + timedelta(days=200)).isoformat())
        driver = await created(await fleet[OWNER].post("/drivers", body))
        ids.append(UUID(driver["id"]))
        await fleet.change(
            Driver, Driver.id == ids[-1], license_expires_on=today + timedelta(days=days)
        )
    sweep = sweeper(fleet)
    assert await sweep.sweep(fleet.organization_id) == 2
    assert await recorded(fleet) == {"driver.license_expiring": 1, "driver.license_expired": 1}
    # The expiring licence runs out: one more, for the same date.
    await fleet.change(Driver, Driver.id == ids[2], status=DriverStatus.INACTIVE)
    assert await sweep.sweep(fleet.organization_id) == 0
    # Renewed: nothing until the new date comes near.
    await fleet.change(Driver, Driver.id == ids[0], license_expires_on=today + timedelta(days=1000))
    assert await sweep.sweep(fleet.organization_id) == 0


# --------------------------------------------------------------------- devices
async def fit_device(fleet: Fleet, *, heard_ago: float | None, bound_ago: float = 86400) -> UUID:
    """A device on the fleet's vehicle, last heard from ``heard_ago`` seconds ago."""
    now = datetime.now(UTC)
    device = await created(
        await fleet[OWNER].post("/devices", {"serial_number": f"SN-{uuid4().hex[:10]}"})
    )
    await created(
        await fleet[OWNER].post(
            f"/devices/{device['id']}/provision", {"vehicle_id": fleet.vehicle["id"]}
        )
    )
    device_id = UUID(device["id"])
    await fleet.change(Device, Device.id == device_id, bound_at=now - timedelta(seconds=bound_ago))
    if heard_ago is not None:
        await heard(fleet, device_id, heard_ago)
    return device_id


async def heard(fleet: Fleet, device_id: UUID, ago: float) -> None:
    await fleet.change(
        DeviceCredential,
        DeviceCredential.device_id == device_id,
        last_used_at=datetime.now(UTC) - timedelta(seconds=ago),
    )


async def test_a_device_is_announced_once_per_silence(fleet: Fleet) -> None:
    device_id = await fit_device(fleet, heard_ago=60)
    sweep = sweeper(fleet)
    assert await sweep.sweep(fleet.organization_id) == 0
    # The default limit is 900 s, plus the grace period.
    await heard(fleet, device_id, 1000)
    assert await sweep.sweep(fleet.organization_id) == 0
    await heard(fleet, device_id, 1300)
    assert await sweep.sweep(fleet.organization_id) == 1
    assert await sweep.sweep(fleet.organization_id) == 0
    # It came back and went silent again: a new episode.
    await heard(fleet, device_id, 1250)
    assert await sweep.sweep(fleet.organization_id) == 1
    await fleet.dispatch()
    assert await fleet.told() == {MANAGER}


async def test_a_device_never_heard_from_is_announced(fleet: Fleet) -> None:
    await fit_device(fleet, heard_ago=None, bound_ago=7200)
    assert await sweeper(fleet).sweep(fleet.organization_id) == 1
    await fleet.dispatch()
    (notification,) = await fleet.notifications()
    assert notification.body == "It has not reported since it was fitted."


async def test_only_devices_in_service_are_judged(fleet: Fleet) -> None:
    await fit_device(fleet, heard_ago=5000)
    await fleet.change(Vehicle, Vehicle.id == fleet.vehicle_id, status=VehicleStatus.MAINTENANCE)
    assert await sweeper(fleet).sweep(fleet.organization_id) == 0


async def test_a_silent_vehicle_is_announced_once_not_twice(fleet: Fleet) -> None:
    """The vehicle's alert already says what the device's silence would."""
    await fit_device(fleet, heard_ago=2000)
    received = datetime.now(UTC) - timedelta(seconds=2000)
    async with fleet.tenants.factory() as session:
        session.add(
            GpsTelemetry(
                event_id=uuid4(),
                vehicle_id=fleet.vehicle_id,
                latitude=52.5,
                longitude=13.4,
                speed_kmh=0,
                recorded_at=received,
                received_at=received,
            )
        )
        await session.commit()

    def monitor(*, dry_run: bool) -> InactivityMonitor:
        return InactivityMonitor(
            fleet.tenants.factory,
            threshold_seconds=600,
            vehicle_scope=[fleet.vehicle_id],
            dry_run=dry_run,
        )

    assert (await monitor(dry_run=True).run_cycle()).alerts_created == 1
    assert await recorded(fleet) == {}
    for _ in range(2):
        await monitor(dry_run=False).run_cycle()
    await sweeper(fleet).sweep(fleet.organization_id)
    assert await recorded(fleet) == {"vehicle.inactive": 1}
    await fleet.dispatch()
    (notification,) = await fleet.notifications()
    assert notification.title.endswith("stopped reporting its position")


async def test_refused_credentials_are_announced_at_the_threshold(fleet: Fleet) -> None:
    await fit_device(fleet, heard_ago=10)
    async with fleet.tenants.factory() as session:
        key_id = await session.scalar(
            select(DeviceCredential.key_id).where(DeviceCredential.vehicle_id == fleet.vehicle_id)
        )

        def refusal(reason: str) -> Any:
            return AuditEvent(
                action="device.auth_failed",
                resource_type="device_credential",
                resource_id=str(key_id),
                outcome="denied",
                actor_label="device",
                organization_id=fleet.organization_id,
                details={"key_id": key_id, "reason": reason},
            )

        session.add_all([refusal("bad_secret") for _ in range(4)])
        await session.commit()
        sweep = sweeper(fleet)
        assert await sweep.sweep(fleet.organization_id) == 0
        session.add(refusal("revoked"))
        await session.commit()
    assert await sweep.sweep(fleet.organization_id) == 1
    assert await sweep.sweep(fleet.organization_id) == 0
    await fleet.dispatch()
    assert await fleet.told() == {OWNER, MANAGER}
    assert key_id is not None
    assert all(key_id not in f"{n.title} {n.body}" for n in await fleet.notifications())


# ------------------------------------------------------------------ the sweep
async def test_concurrent_sweeps_record_each_occurrence_once(fleet: Fleet) -> None:
    now = datetime.now(UTC)
    for days in (1, 2):
        await schedule(fleet, now + timedelta(days=days))
    await fit_device(fleet, heard_ago=5000)
    counts = await asyncio.gather(*(sweeper(fleet).sweep(fleet.organization_id) for _ in range(5)))
    assert sum(counts) == 3


async def test_the_sweep_skips_inactive_organizations_and_stays_inside_each(
    tenants: TenancyHarness, fleet: Fleet
) -> None:
    other = await build_fleet(tenants, (OWNER,))
    for each in (fleet, other):
        await schedule(each, datetime.now(UTC) + timedelta(days=1))
    await fleet.change(
        Organization,
        Organization.id == other.organization_id,
        status=OrganizationStatus.SUSPENDED,
    )
    await sweeper(fleet).run()
    assert await recorded(fleet) == {"maintenance.due": 1}
    assert await recorded(other) == {}
