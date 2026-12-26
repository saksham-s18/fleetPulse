"""The demo seed: complete, repeatable, limited to one organization and removable."""

import asyncio
from collections import Counter
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from redis.asyncio import Redis
from sqlalchemy import func, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import AuditEvent, Driver, Shipment, Vehicle
from app.repositories.live_location import LiveLocationStoreError
from app.schemas.gps import GpsEvent
from app.security.permissions import OrganizationRole
from simulator.demo import fleet
from simulator.demo import reset as reset_module
from simulator.demo.account import require_membership
from simulator.demo.check import created_ids, problems, summary
from simulator.demo.journeys import drives
from simulator.demo.records import DemoConflictError, DemoError
from simulator.demo.reset import reset
from tests.integration.demo_support import Demo, Interrupted
from tests.integration.tenancy_support import (
    TenancyHarness,
    created,
    driver_body,
    shipment_body,
    tenancy_harness,
    vehicle_body,
)

pytestmark = [pytest.mark.postgres_redis, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def harness(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[TenancyHarness]:
    async for item in tenancy_harness(
        db_session_factory, device_ingest_rate_limit_enabled=False, analytics_cache_ttl_seconds=0
    ):
        yield item


@pytest_asyncio.fixture
async def demo(harness: TenancyHarness, redis_client: Redis, tmp_path: Path) -> Demo:
    return await Demo.create(harness, redis_client, tmp_path, "Mine")


async def test_a_seeded_organization_can_be_explored(demo: Demo) -> None:
    demo.journeys = drives
    assert await demo.seed() is True

    # What each page lists, read as the owner.
    vehicles = (await demo.get("/vehicles", page_size=50))["items"]
    assert Counter(item["status"] for item in vehicles) == {
        "active": 8, "maintenance": 1, "inactive": 1,
    }  # fmt: skip
    drivers = (await demo.get("/drivers", page_size=50))["items"]
    assert len(drivers) == 8
    assert {item["license_status"] for item in drivers} == {"valid", "expiring", "expired"}
    devices = (await demo.get("/devices", page_size=50))["items"]
    assert len(devices) == 10 and len({item["vehicle_id"] for item in devices}) == 10
    shipments = (await demo.get("/shipments", page_size=50))["items"]
    assert Counter(item["status"] for item in shipments) == Counter(
        item.outcome for item in fleet.SHIPMENTS
    )
    assert len((await demo.get("/routes", page_size=50))["items"]) == 5
    assert len((await demo.get("/geofences", page_size=50))["items"]) == 4
    planned = await demo.get("/maintenance/summary")
    assert planned["overdue"] == planned["due_soon"] == planned["in_progress"] == 1

    # What the workers made of the positions.
    alerts = (await demo.get("/alerts", page_size=100))["items"]
    assert {
        "GEOFENCE_ENTER", "GEOFENCE_EXIT", "ROUTE_DEVIATION", "SHIPMENT_DELAY", "PROLONGED_STOP",
    } <= {item["type"] for item in alerts}  # fmt: skip
    by_reference = {item["reference"]: item["id"] for item in shipments}
    delays = {}
    for shipment in fleet.SHIPMENTS:
        if shipment.outcome == "in_transit":
            found = await demo.get(f"/shipments/{by_reference[shipment.reference]}/intelligence")
            delays[shipment.reference] = found["delay"]["status"]
    assert delays == {
        "DEMO-1013": "on_time", "DEMO-1014": "delayed", "DEMO-1015": "severely_delayed",
        "DEMO-1016": "on_time", "DEMO-1017": "on_time",
    }  # fmt: skip

    # A month of figures.
    fleet_figures = await demo.get("/analytics/fleet")
    assert fleet_figures["current"]["trips_completed"] >= 15
    async with demo.harness.factory() as session:
        late = await session.scalar(
            select(func.count()).where(
                Shipment.organization_id == demo.organization_id,
                Shipment.delivered_at > Shipment.expected_delivery_at,
            )
        )
        days = await session.scalar(
            select(func.count(func.date(Shipment.delivered_at).distinct())).where(
                Shipment.organization_id == demo.organization_id
            )
        )
    assert late == 3 and (days or 0) >= 9

    assert await problems(demo.records) == []
    counts = await summary(demo.records)
    assert counts["Vehicles"] == 10 and counts["Positions"] == demo.sent
    state = demo.store.load(demo.organization_id)
    assert state is not None and state.ready
    assert len(state.vehicles) == 6


async def test_the_past_lies_in_the_past(demo: Demo) -> None:
    now = datetime.now(UTC)
    await demo.seed(now)
    shipments = {
        item["reference"]: item for item in (await demo.get("/shipments", page_size=50))["items"]
    }
    drive = {item.shipment: item for item in drives(now) if item.shipment}
    for shipment in fleet.SHIPMENTS:
        row = shipments[shipment.reference]
        entered = datetime.fromisoformat(row["created_at"])
        assert entered < now
        if shipment.outcome != "delivered":
            continue
        delivered = datetime.fromisoformat(row["delivered_at"])
        assert timedelta() < delivered - drive[shipment.reference].arrived < timedelta(minutes=20)
        history = await demo.get(f"/analytics/shipments/{row['id']}")
        moments = [datetime.fromisoformat(item["changed_at"]) for item in history["history"]]
        assert moments == sorted(moments) and moments[0] > entered and moments[-1] == delivered
        [assignment] = (await demo.get(f"/shipments/{row['id']}/assignments"))["items"]
        assert assignment["ended_at"] is not None
        assert entered < datetime.fromisoformat(assignment["assigned_at"]) < delivered


async def test_seeding_again_changes_nothing(demo: Demo) -> None:
    await demo.seed()
    before, sent, changes = await demo.fingerprint(), demo.sent, demo.api.changes
    assert await demo.seed() is False
    assert await demo.fingerprint() == before
    assert (demo.sent, demo.api.changes) == (sent, changes)


async def test_an_interrupted_seed_is_continued(demo: Demo) -> None:
    for stop in (5, 40, 90, 125):
        demo.api.fail_after = stop
        with pytest.raises(Interrupted):
            await demo.seed()
    demo.api.fail_after = None
    assert await demo.seed() is True
    assert await problems(demo.records) == []
    # Nothing was created or sent twice.
    positions = sum(len(drive.fixes) for drive in demo.journeys(datetime.now(UTC)))
    assert demo.sent == positions
    assert (await summary(demo.records))["Shipments"] == 20


async def test_another_organization_is_neither_read_nor_changed(
    demo: Demo, harness: TenancyHarness, redis_client: Redis, tmp_path: Path
) -> None:
    other = await Demo.create(harness, redis_client, tmp_path, "Theirs")
    await created(await other.owner.post("/vehicles", vehicle_body()))
    await created(await other.owner.post("/drivers", driver_body()))
    before = await other.fingerprint()

    await demo.seed()
    assert await other.fingerprint() == before
    # The same demo fits into a second organization, and each reset removes one of them.
    await other.seed()
    theirs = await other.fingerprint()
    await reset(demo.records, demo.store, demo.workers.live, settle_seconds=0)
    assert await other.fingerprint() == theirs
    assert await problems(other.records) == []
    assert other.store.load(other.organization_id) is not None


async def test_reset_removes_the_demo_and_only_the_demo(demo: Demo) -> None:
    mine = await created(await demo.owner.post("/vehicles", vehicle_body()))
    driver = await created(await demo.owner.post("/drivers", driver_body()))
    shipment = await created(await demo.owner.post("/shipments", shipment_body()))
    body = {"vehicle_id": mine["id"], "driver_id": driver["id"], "shipment_id": shipment["id"]}
    await created(await demo.owner.post("/assignments", body))
    before = await demo.rows()
    fingerprint = await demo.fingerprint()

    await demo.seed()
    seeded = await demo.get("/vehicles", page_size=50)
    ids = [UUID(item["id"]) for item in seeded["items"] if item["id"] != mine["id"]]
    live = [vehicle_id for vehicle_id in ids if await demo.workers.live.latest(vehicle_id)]
    assert len(live) >= 6
    result = await reset(demo.records, demo.store, demo.workers.live, settle_seconds=0)

    assert result.kept == []
    after = await demo.rows()
    # The audit log is never rewritten.
    assert after.pop("audit_events") > before.pop("audit_events")
    assert after == before
    assert await demo.fingerprint() == fingerprint
    assert demo.store.load(demo.organization_id) is None
    assert [await demo.workers.live.latest(vehicle_id) for vehicle_id in live] == [None] * len(live)
    assert (await demo.owner.get("/organizations")).json()[0]["role"] == "owner"

    # And there can be a new one.
    assert await demo.seed() is True


async def test_reset_that_fails_removes_nothing_and_can_be_repeated(demo: Demo) -> None:
    """Redis is away: the live positions could not be removed, so nothing is."""
    demo.journeys = lambda anchor: []
    await demo.seed()
    before = await demo.fingerprint()

    class Away:
        async def delete(self, vehicle_id: UUID) -> None:
            raise LiveLocationStoreError("live-location delete failed")

    with pytest.raises(LiveLocationStoreError):
        await reset(demo.records, demo.store, Away(), settle_seconds=0)
    assert await demo.fingerprint() == before
    # The traffic stopped with the first attempt; the seed hands its vehicles over again.
    assert demo.store.load(demo.organization_id) is None
    assert await demo.seed() is False
    state = demo.store.load(demo.organization_id)
    assert state is not None and state.ready and len(state.vehicles) == 6

    result = await reset(demo.records, demo.store, demo.workers.live, settle_seconds=0)
    assert result.removed["vehicles"] == 10


async def test_reset_does_not_wait_forever_for_a_vehicle_that_goes_on_reporting(
    demo: Demo,
) -> None:
    demo.journeys = lambda anchor: []
    await demo.seed()
    before = await demo.rows()
    vehicle_id = min((await created_ids(demo.records))["vehicle"])

    async def report() -> None:
        while True:
            now = datetime.now(UTC)
            event = GpsEvent(
                event_id=uuid4(), vehicle_id=vehicle_id, latitude=52.5, longitude=13.4,
                speed_kmph=0, heading=0, recorded_at=now,
            )  # fmt: skip
            await demo.workers.telemetry.handle(event)

    reporting = asyncio.create_task(report())
    try:
        with pytest.raises(DemoError, match="still report"):
            async with asyncio.timeout(30):
                await reset(demo.records, demo.store, demo.workers.live, settle_seconds=0.2)
    finally:
        reporting.cancel()
        await asyncio.gather(reporting, return_exceptions=True)
    after = await demo.rows()
    assert after.pop("gps_telemetry") > 0
    assert after == before


async def test_what_reset_keeps_is_decided_while_nobody_can_change_it(
    demo: Demo, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Or an assignment that the user makes at this moment would be removed with the demo."""
    demo.journeys = lambda anchor: []
    await demo.seed()
    ids = await created_ids(demo.records)
    decide = reset_module._spare
    locked: list[str] = []

    async def spare(*arguments: Any) -> None:
        for model, kind in ((Vehicle, "vehicle"), (Driver, "driver"), (Shipment, "shipment")):
            async with demo.harness.factory() as other:
                row = select(model.id).where(model.id.in_(ids[kind])).limit(1)
                with pytest.raises(DBAPIError, match="could not obtain lock"):
                    # What the foreign key of a new assignment asks for.
                    await other.execute(row.with_for_update(key_share=True, read=True, nowait=True))
                locked.append(kind)
        await decide(*arguments)

    monkeypatch.setattr(reset_module, "_spare", spare)
    await reset(demo.records, demo.store, demo.workers.live, settle_seconds=0)
    assert locked == ["vehicle", "driver", "shipment"]


async def test_reset_keeps_what_the_users_own_records_need(demo: Demo) -> None:
    await demo.seed()
    vehicles = (await demo.get("/vehicles", page_size=50))["items"]
    new = next(item for item in vehicles if item["registration_number"] == "B-FP 110")
    driver = await created(await demo.owner.post("/drivers", driver_body()))
    shipment = await created(await demo.owner.post("/shipments", shipment_body()))
    body = {"vehicle_id": new["id"], "driver_id": driver["id"], "shipment_id": shipment["id"]}
    await created(await demo.owner.post("/assignments", body))

    result = await reset(demo.records, demo.store, demo.workers.live, settle_seconds=0)

    assert result.kept == ["vehicle B-FP 110"]
    left = (await demo.get("/vehicles", page_size=50))["items"]
    assert [item["id"] for item in left] == [new["id"]]
    assert len((await demo.get(f"/shipments/{shipment['id']}/assignments"))["items"]) == 1


async def test_a_record_with_the_same_number_is_never_taken_over(demo: Demo) -> None:
    own = vehicle_body(registration_number="B-FP 103")
    await created(await demo.owner.post("/vehicles", own))
    before = await demo.fingerprint()
    with pytest.raises(DemoConflictError, match="B-FP 103"):
        await demo.seed()
    assert await demo.fingerprint() == before
    async with demo.harness.factory() as session:
        count = select(func.count()).select_from(Vehicle)
        owned = count.where(Vehicle.organization_id == demo.organization_id)
        assert await session.scalar(owned) == 1


async def test_only_owners_and_admins_of_this_database_are_accepted(demo: Demo) -> None:
    factory, organization_id = demo.harness.factory, demo.organization_id
    await require_membership(factory, organization_id, demo.owner.user_id)
    admin = await demo.harness.member(organization_id, OrganizationRole.ADMIN)
    await require_membership(factory, organization_id, admin.user_id)
    manager = await demo.harness.member(organization_id, OrganizationRole.FLEET_MANAGER)
    for user_id in (manager.user_id, uuid4()):
        with pytest.raises(DemoError):
            await require_membership(factory, organization_id, user_id)


async def test_reset_without_a_demo_does_nothing(demo: Demo) -> None:
    await created(await demo.owner.post("/vehicles", vehicle_body(registration_number="B-FP 101")))
    before = await demo.fingerprint()
    result = await reset(demo.records, demo.store, demo.workers.live, settle_seconds=0)
    assert result.removed == {} and await demo.fingerprint() == before


async def test_a_mixed_up_reference_is_reported(demo: Demo) -> None:
    """The check looks at the rows; it does not repeat what the seed believes."""
    await demo.seed()
    async with demo.harness.factory() as session:
        shipment = await session.scalar(
            select(Shipment).where(
                Shipment.organization_id == demo.organization_id, Shipment.reference == "DEMO-1002"
            )
        )
        assert shipment is not None
        shipment.delivered_at = None
        await session.commit()
    assert any("DEMO-1002" in problem for problem in await problems(demo.records))


async def test_every_step_is_in_the_audit_log(demo: Demo) -> None:
    await demo.seed()
    async with demo.harness.factory() as session:
        actions = Counter(
            await session.scalars(
                select(AuditEvent.action).where(AuditEvent.organization_id == demo.organization_id)
            )
        )
    assert actions["demo.seed_started"] == actions["demo.seed_completed"] == 1
    assert actions["vehicle.create"] == 10 and actions["shipment.create"] == 20
    assert actions["shipment.status"] >= 16 + 11
