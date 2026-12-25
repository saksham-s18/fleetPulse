"""Every status change of a shipment or vehicle leaves a dated record."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

import pytest
from sqlalchemy import select

from app.models import Shipment, StatusChange, Vehicle
from app.models.enums import ShipmentStatus, VehicleStatus
from app.models.tenant import TenantIsolationError
from app.security.permissions import OrganizationRole
from app.security.tenancy import tenant_scope
from tests.integration.tenancy_support import (
    TenancyHarness,
    created,
    driver_body,
    shipment_body,
    vehicle_body,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def history(tenants: TenancyHarness, **subject: UUID) -> list[tuple[str | None, str]]:
    async with tenants.factory() as session:
        rows = await session.scalars(
            select(StatusChange).filter_by(**subject).order_by(StatusChange.changed_at)
        )
        return [(row.from_status, row.to_status) for row in rows]


async def test_a_delivery_is_recorded_step_by_step(tenants: TenancyHarness) -> None:
    owner = await tenants.member(await tenants.organization(), OrganizationRole.OWNER)
    vehicle = await created(await owner.post("/vehicles", vehicle_body()))
    driver = await created(await owner.post("/drivers", driver_body()))
    shipment = await created(await owner.post("/shipments", shipment_body()))
    subject = {"shipment_id": UUID(shipment["id"])}
    # Creation is `shipments.created_at`; only changes are recorded.
    assert await history(tenants, **subject) == []

    body = {
        "vehicle_id": vehicle["id"],
        "driver_id": driver["id"],
        "shipment_id": shipment["id"],
    }
    first = await created(await owner.post("/assignments", body))
    assert (await owner.post(f"/assignments/{first['id']}/end")).status_code == 200
    await created(await owner.post("/assignments", body))
    for status in ("in_transit", "delivered"):
        answer = await owner.patch(f"/shipments/{shipment['id']}/status", {"status": status})
        assert answer.status_code == 200, answer.text

    assert await history(tenants, **subject) == [
        ("created", "assigned"),
        ("assigned", "created"),
        ("created", "assigned"),
        ("assigned", "in_transit"),
        ("in_transit", "delivered"),
    ]
    async with tenants.factory() as session:
        last = await session.scalar(
            select(StatusChange)
            .filter_by(to_status="delivered", **subject)
            .join(Shipment, Shipment.id == StatusChange.shipment_id)
            .where(Shipment.delivered_at == StatusChange.changed_at)
        )
    assert last is not None, "the change and `delivered_at` are the same instant"


async def test_vehicle_service_changes_are_recorded(tenants: TenancyHarness) -> None:
    owner = await tenants.member(await tenants.organization(), OrganizationRole.OWNER)
    vehicle = await created(await owner.post("/vehicles", vehicle_body()))
    path = f"/vehicles/{vehicle['id']}"
    assert (await owner.post(f"{path}/deactivate")).status_code == 200
    # An edit that does not touch the status is not a status change.
    assert (await owner.patch(path, {"vehicle_type": "truck"})).status_code == 200
    assert (await owner.patch(f"{path}/status", {"status": "active"})).status_code == 200
    assert await history(tenants, vehicle_id=UUID(vehicle["id"])) == [
        ("active", "inactive"),
        ("inactive", "active"),
    ]


async def test_a_rolled_back_change_leaves_no_record(tenants: TenancyHarness) -> None:
    owner = await tenants.member(await tenants.organization(), OrganizationRole.OWNER)
    vehicle_id = UUID((await created(await owner.post("/vehicles", vehicle_body())))["id"])
    async with tenants.factory() as session:
        vehicle = await session.get_one(Vehicle, vehicle_id)
        vehicle.status = VehicleStatus.INACTIVE
        await session.flush()
        await session.rollback()
    assert await history(tenants, vehicle_id=vehicle_id) == []


async def test_the_record_belongs_to_the_owner_of_the_row(tenants: TenancyHarness) -> None:
    """Workers change rows without a tenant bound; the row decides, not the context."""
    organization_id, other = await tenants.organization(), await tenants.organization()
    owner = await tenants.member(organization_id, OrganizationRole.OWNER)
    shipment_id = UUID((await created(await owner.post("/shipments", shipment_body())))["id"])
    async with tenants.factory() as session:
        shipment = await session.get_one(Shipment, shipment_id)
        shipment.status = ShipmentStatus.CANCELLED
        await session.commit()
        row = await session.scalar(select(StatusChange).filter_by(shipment_id=shipment_id))
        assert row is not None and row.organization_id == organization_id
        with tenant_scope(other):
            assert await session.scalar(select(StatusChange).filter_by(id=row.id)) is None
            session.add(
                StatusChange(
                    organization_id=organization_id,
                    shipment_id=shipment_id,
                    to_status="created",
                    changed_at=datetime.now(UTC),
                )
            )
            with pytest.raises(TenantIsolationError):
                await session.flush()
