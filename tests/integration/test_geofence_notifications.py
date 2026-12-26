"""Crossing a geofence: the event log, notifications, and safe concurrent editing."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import select

from app.models import Alert, IntelligenceEvent
from app.schemas.gps import GpsEvent
from app.security.permissions import OrganizationRole
from app.services.geofence_evaluation import EvaluationResult, GeofenceEvaluator
from app.services.geometry import Point
from tests.integration.geo_support import offset
from tests.integration.notification_support import Fleet, build_fleet
from tests.integration.tenancy_support import TenancyHarness, created

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER, MANAGER = OrganizationRole.OWNER, OrganizationRole.FLEET_MANAGER
DISPATCHER = OrganizationRole.DISPATCHER


@pytest_asyncio.fixture
async def fleet(tenants: TenancyHarness) -> Fleet:
    return await build_fleet(tenants)


class Zone:
    """A circle of 500 m and a vehicle that drives through it."""

    def __init__(self, fleet: Fleet, body: dict[str, Any], center: Point) -> None:
        self.fleet, self.body, self.center = fleet, body, center
        self.start = datetime.now(UTC) - timedelta(minutes=10)
        self.evaluator = GeofenceEvaluator(fleet.tenants.factory, cache_ttl_seconds=0)

    @classmethod
    async def create(cls, fleet: Fleet, **values: Any) -> Zone:
        center = (random.uniform(-60, -40), random.uniform(-170, 170))
        body = await created(
            await fleet[OWNER].post(
                "/geofences",
                {
                    "name": "Depot North",
                    "shape": "circle",
                    "center_latitude": center[0],
                    "center_longitude": center[1],
                    "radius_meters": 500,
                    **values,
                },
            )
        )
        return cls(fleet, body, center)

    def position(self, east: float, seconds: float, **values: Any) -> GpsEvent:
        latitude, longitude = offset(self.center, 0, east)
        return GpsEvent.model_validate(
            {
                "event_id": uuid4(),
                "vehicle_id": self.fleet.vehicle_id,
                "latitude": latitude,
                "longitude": longitude,
                "speed_kmph": 30.0,
                "recorded_at": self.start + timedelta(seconds=seconds),
                **values,
            }
        )

    async def drive(self, *east: float) -> None:
        for index, distance in enumerate(east):
            await self.evaluator.evaluate(self.position(distance, index * 10))

    async def events(self) -> Sequence[IntelligenceEvent]:
        async with self.fleet.tenants.factory() as session:
            return list(
                await session.scalars(
                    select(IntelligenceEvent)
                    .where(
                        IntelligenceEvent.vehicle_id == self.fleet.vehicle_id,
                        IntelligenceEvent.event_type.like("vehicle.geofence%"),
                    )
                    .order_by(IntelligenceEvent.occurred_at)
                )
            )


async def test_every_crossing_is_recorded_and_silent_by_default(fleet: Fleet) -> None:
    zone = await Zone.create(fleet)
    assert (zone.body["notify_on_enter"], zone.body["notify_on_exit"]) == (False, False)
    await zone.drive(2000, 100, 2000)

    events = await zone.events()
    assert [event.event_type for event in events] == [
        "vehicle.geofence_entered",
        "vehicle.geofence_left",
    ]
    assert all(event.organization_id == fleet.organization_id for event in events)
    assert events[0].payload["geofence_id"] == zone.body["id"]
    assert events[0].payload["geofence_name"] == "Depot North"
    assert UUID(events[0].payload["alert_id"])
    assert not any(event.notification_pending for event in events)
    await fleet.dispatch()
    assert await fleet.notifications() == []
    # The vehicle's own timeline tells the same story.
    path = f"/vehicles/{fleet.vehicle_id}/intelligence/events?event_type=vehicle.geofence_left"
    assert (await fleet[OWNER].get(path)).json()["total"] == 1


async def test_a_crossing_people_asked_for_is_announced_once(fleet: Fleet) -> None:
    zone = await Zone.create(fleet, notify_on_exit=True)
    await zone.drive(100, 2000)
    await fleet.dispatch()

    assert await fleet.told() == {MANAGER, DISPATCHER}
    (notification,) = await fleet.notifications(fleet[MANAGER])
    assert notification.title == f"{fleet.vehicle['registration_number']} left Depot North"
    assert notification.category.value == "vehicle"
    assert notification.severity.value == "warning"
    assert notification.subject == {
        "vehicle_id": str(fleet.vehicle_id),
        "geofence_id": zone.body["id"],
    }
    # Coordinates stay in FleetPulse: an e-mail leaves the system.
    assert f"{zone.center[0]:.2f}" not in notification.title + notification.body


async def test_redelivered_late_and_concurrent_positions_announce_nothing_twice(
    fleet: Fleet,
) -> None:
    zone = await Zone.create(fleet, notify_on_enter=True, notify_on_exit=True)
    entry = zone.position(100, 60)

    async def deliver(event: GpsEvent) -> EvaluationResult:
        return await GeofenceEvaluator(fleet.tenants.factory, cache_ttl_seconds=0).evaluate(event)

    results = await asyncio.gather(*(deliver(entry) for _ in range(5)))
    assert sum(result.transitions for result in results) == 1
    late = await deliver(zone.position(5000, 30))  # recorded before the vehicle entered
    assert (late.out_of_order, late.transitions) == (1, 0)
    await fleet.dispatch()
    assert [event.event_type for event in await zone.events()] == ["vehicle.geofence_entered"]
    (told,) = await fleet.notifications(fleet[MANAGER])
    assert told.title == f"{fleet.vehicle['registration_number']} entered Depot North"


async def test_an_old_position_is_recorded_but_is_not_news(fleet: Fleet) -> None:
    zone = await Zone.create(fleet, notify_on_enter=True)
    zone.start = datetime.now(UTC) - timedelta(days=5)
    await zone.drive(100)
    result = await fleet.dispatch()
    assert result.outcomes["stale"] == 1
    assert len(await zone.events()) == 1
    assert await fleet.notifications() == []


async def test_a_deleted_geofence_keeps_its_history(fleet: Fleet) -> None:
    zone = await Zone.create(fleet, notify_on_enter=True)
    await zone.drive(100)
    assert (await fleet[OWNER].delete(f"/geofences/{zone.body['id']}")).status_code == 204
    await fleet.dispatch()
    (told,) = await fleet.notifications(fleet[MANAGER])
    assert told.title.endswith("entered Depot North")
    assert "geofence_id" not in told.subject  # there is nothing left to open
    async with fleet.tenants.factory() as session:
        alert = await session.scalar(select(Alert).where(Alert.vehicle_id == fleet.vehicle_id))
    assert alert is not None and alert.details["geofence_name"] == "Depot North"


async def test_another_organizations_vehicle_crosses_nothing(
    fleet: Fleet, tenants: TenancyHarness
) -> None:
    zone = await Zone.create(fleet, notify_on_enter=True)
    other = await build_fleet(tenants, (OWNER,))
    event = zone.position(100, 0, vehicle_id=other.vehicle_id)
    assert (await zone.evaluator.evaluate(event)).evaluated == 0
    assert await other.notifications() == [] and await zone.events() == []


# ------------------------------------------------------------------- management
async def test_the_flags_can_be_changed_and_names_searched(fleet: Fleet) -> None:
    zone = await Zone.create(fleet)
    await Zone.create(fleet, name="Harbour 100%")
    path = f"/geofences/{zone.body['id']}"
    changed = (await fleet[OWNER].patch(path, {"notify_on_enter": True})).json()
    assert (changed["notify_on_enter"], changed["notify_on_exit"]) == (True, False)
    assert (await fleet[OWNER].patch(path, {"notify_on_exit": None})).status_code == 422

    async def found(q: str) -> list[str]:
        page = (await fleet[OWNER].get("/geofences", params={"q": q})).json()
        return [item["name"] for item in page["items"]]

    assert await found("depot") == ["Depot North"]
    assert await found("100%") == ["Harbour 100%"]
    assert await found("nowhere") == []


async def test_two_people_cannot_overwrite_each_others_area(fleet: Fleet) -> None:
    zone = await Zone.create(fleet)
    path, seen = f"/geofences/{zone.body['id']}", zone.body["updated_at"]
    results = await asyncio.gather(
        *(
            fleet[role].patch(path, {"name": f"By {role.value}", "expected_updated_at": seen})
            for role in (OWNER, MANAGER)
        )
    )
    assert sorted(response.status_code for response in results) == [200, 409]
    refused = next(response for response in results if response.status_code == 409)
    assert refused.json()["error"]["code"] == "stale_update"
