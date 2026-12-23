"""Vehicle, driver and maintenance workflows."""

import asyncio
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

from app.models import GpsTelemetry
from app.security.permissions import OrganizationRole
from tests.integration.tenancy_support import (
    Actor,
    TenancyHarness,
    created,
    driver_body,
    shipment_body,
    vehicle_body,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def owner(tenants: TenancyHarness) -> Actor:
    return await tenants.member(await tenants.organization(), OrganizationRole.OWNER)


async def new_vehicle(owner: Actor, **values: Any) -> dict[str, Any]:
    return await created(await owner.post("/vehicles", vehicle_body(**values)))


async def new_driver(owner: Actor, **values: Any) -> dict[str, Any]:
    return await created(await owner.post("/drivers", driver_body(**values)))


async def ship(owner: Actor, vehicle: dict[str, Any], driver: dict[str, Any]) -> Any:
    shipment = await created(await owner.post("/shipments", shipment_body()))
    return await owner.post(
        "/assignments",
        {"vehicle_id": vehicle["id"], "driver_id": driver["id"], "shipment_id": shipment["id"]},
    )


def ids(page: Any) -> set[str]:
    return {item["id"] for item in page.json()["items"]}


# -- vehicles --------------------------------------------------------------------


async def test_vehicle_profile_fields_and_filters(owner: Actor) -> None:
    truck = await new_vehicle(
        owner, vehicle_type="truck", capacity_kg=12000, capacity_volume_m3=60.5, fuel_type="diesel"
    )
    van = await new_vehicle(owner, capacity_kg=900, fuel_type="electric")
    plain = await new_vehicle(owner)
    assert (truck["capacity_kg"], truck["fuel_type"]) == (12000, "diesel")
    assert plain["fuel_type"] is None and plain["capacity_kg"] is None

    assert ids(await owner.get("/vehicles?fuel_type=electric")) == {van["id"]}
    assert ids(await owner.get("/vehicles?min_capacity_kg=1000")) == {truck["id"]}
    fragment = van["registration_number"][3:9].lower()
    assert ids(await owner.get(f"/vehicles?q={fragment}")) == {van["id"]}
    assert (await owner.get("/vehicles?q=%25")).json()["total"] == 0

    changed = await owner.patch(f"/vehicles/{van['id']}", {"capacity_kg": None})
    assert changed.json()["capacity_kg"] is None
    for invalid in ({"capacity_kg": -1}, {"fuel_type": "coal"}, {"capacity_volume_m3": 1e9}):
        assert (await owner.post("/vehicles", vehicle_body(**invalid))).status_code == 422, invalid


async def test_driver_pairing_lifecycle(owner: Actor) -> None:
    vehicle, other = await new_vehicle(owner), await new_vehicle(owner)
    first, second = await new_driver(owner), await new_driver(owner)
    path = f"/vehicles/{vehicle['id']}/driver"

    paired = await owner.put(path, {"driver_id": first["id"]})
    assert paired.status_code == 200, paired.text
    # Repeating the request changes nothing.
    again = await owner.put(path, {"driver_id": first["id"]})
    assert again.json()["id"] == paired.json()["id"]
    # One vehicle per driver: moving a driver needs an explicit release.
    busy = await owner.put(f"/vehicles/{other['id']}/driver", {"driver_id": first["id"]})
    assert busy.status_code == 409
    # Another driver replaces the current one and history is kept.
    assert (await owner.put(path, {"driver_id": second["id"]})).status_code == 200
    history = (await owner.get(f"/vehicles/{vehicle['id']}/driver-history")).json()
    assert [(item["driver"]["id"], item["end_reason"]) for item in history["items"]] == [
        (second["id"], None),
        (first["id"], "replaced"),
    ]
    assert ids(await owner.get("/vehicles?has_driver=true")) == {vehicle["id"]}
    assert ids(await owner.get("/vehicles?has_driver=false")) == {other["id"]}

    overview = (await owner.get(f"/drivers/{second['id']}/overview")).json()
    assert overview["vehicle"]["id"] == vehicle["id"]
    assert (await owner.delete(path)).status_code == 204
    assert (await owner.delete(path)).status_code == 404
    drove = (await owner.get(f"/drivers/{second['id']}/vehicle-history")).json()
    assert [item["vehicle"]["id"] for item in drove["items"]] == [vehicle["id"]]
    assert drove["items"][0]["ended_at"] is not None


async def test_concurrent_pairing_gives_a_driver_one_vehicle(owner: Actor) -> None:
    driver = await new_driver(owner)
    vehicles = [await new_vehicle(owner) for _ in range(4)]
    results = await asyncio.gather(
        *(
            owner.put(f"/vehicles/{vehicle['id']}/driver", {"driver_id": driver["id"]})
            for vehicle in vehicles
        )
    )
    assert sorted(response.status_code for response in results) == [200, 409, 409, 409]
    drivers = [await new_driver(owner) for _ in range(4)]
    path = f"/vehicles/{vehicles[0]['id']}/driver"
    results = await asyncio.gather(*(owner.put(path, {"driver_id": d["id"]}) for d in drivers))
    assert {response.status_code for response in results} <= {200, 409}
    history = (await owner.get(f"/vehicles/{vehicles[0]['id']}/driver-history")).json()
    assert sum(item["ended_at"] is None for item in history["items"]) == 1


async def test_vehicle_deactivation(owner: Actor) -> None:
    vehicle, driver = await new_vehicle(owner), await new_driver(owner)
    await owner.put(f"/vehicles/{vehicle['id']}/driver", {"driver_id": driver["id"]})
    assignment = await created(await ship(owner, vehicle, driver))
    path = f"/vehicles/{vehicle['id']}/deactivate"
    assert (await owner.post(path)).status_code == 409  # still delivering
    await owner.post(f"/assignments/{assignment['id']}/end")

    done = await owner.post(path)
    assert done.json()["status"] == "inactive"
    assert (await owner.post(path)).status_code == 409
    overview = (await owner.get(f"/vehicles/{vehicle['id']}/overview")).json()
    assert overview["driver"] is None
    assert (
        await owner.put(f"/vehicles/{vehicle['id']}/driver", {"driver_id": driver["id"]})
    ).status_code == 409
    # The history outlives the vehicle's active life.
    history = (await owner.get(f"/vehicles/{vehicle['id']}/driver-history")).json()
    assert history["items"][0]["end_reason"] == "vehicle_deactivated"


async def test_deactivation_and_assignment_cannot_both_win(owner: Actor) -> None:
    for _ in range(5):
        vehicle, driver = await new_vehicle(owner), await new_driver(owner)
        assigned, deactivated = await asyncio.gather(
            ship(owner, vehicle, driver), owner.post(f"/vehicles/{vehicle['id']}/deactivate")
        )
        assert sorted((assigned.status_code, deactivated.status_code)) in (
            [201, 409],
            [200, 409],
        ), (assigned.text, deactivated.text)


async def test_overview_reports_position_freshness_by_organization_settings(
    tenants: TenancyHarness, owner: Actor
) -> None:
    vehicle = await new_vehicle(owner)
    path = f"/vehicles/{vehicle['id']}/overview"
    empty = (await owner.get(path)).json()
    assert empty["vehicle"]["id"] == vehicle["id"]
    assert empty["last_position"] is None

    now = datetime.now(UTC)
    async with tenants.factory() as session:
        session.add_all(
            GpsTelemetry(
                event_id=uuid4(),
                vehicle_id=UUID(vehicle["id"]),
                latitude=lat,
                longitude=13.4,
                speed_kmh=40,
                recorded_at=now - timedelta(seconds=age),
                received_at=now,
            )
            for lat, age in ((52.1, 900), (52.2, 200))
        )
        await session.commit()
    position = (await owner.get(path)).json()["last_position"]
    assert position["latitude"] == 52.2
    assert 199 <= position["age_seconds"] < 230
    assert position["is_stale"] is False
    await owner.patch(
        f"/organizations/{owner.organization_id}/settings", {"gps_stale_after_seconds": 100}
    )
    assert (await owner.get(path)).json()["last_position"]["is_stale"] is True


async def test_maintenance_lifecycle(owner: Actor) -> None:
    vehicle, driver = await new_vehicle(owner), await new_driver(owner)
    base = f"/vehicles/{vehicle['id']}/maintenance"
    due = (datetime.now(UTC) + timedelta(days=3)).isoformat()
    record = await created(
        await owner.post(base, {"kind": "service", "title": "Oil", "scheduled_for": due})
    )
    assert record["status"] == "scheduled"
    second = await created(await owner.post(base, {"kind": "repair", "title": "Tyres"}))

    started = await owner.post(f"/maintenance/{record['id']}/start")
    assert started.json()["status"] == "in_progress"
    assert (await owner.get(f"/vehicles/{vehicle['id']}")).json()["status"] == "maintenance"
    assert (await owner.post(f"/maintenance/{second['id']}/start")).status_code == 409
    assert (await ship(owner, vehicle, driver)).status_code == 409
    back = await owner.patch(f"/vehicles/{vehicle['id']}/status", {"status": "active"})
    assert back.status_code == 409
    assert (
        await owner.patch(f"/vehicles/{vehicle['id']}", {"status": "active"})
    ).status_code == 409
    overview = (await owner.get(f"/vehicles/{vehicle['id']}/overview")).json()
    assert overview["maintenance"]["current"]["id"] == record["id"]

    completed = await owner.post(f"/maintenance/{record['id']}/complete", {"notes": "All good"})
    assert completed.json()["status"] == "completed"
    assert completed.json()["notes"] == "All good"
    assert (await owner.get(f"/vehicles/{vehicle['id']}")).json()["status"] == "active"
    assert (await owner.post(f"/maintenance/{record['id']}/complete")).status_code == 409
    assert (await owner.post(f"/maintenance/{second['id']}/cancel")).json()["status"] == "cancelled"
    assert (await owner.get(f"{base}?status=completed")).json()["total"] == 1


async def test_maintenance_cannot_start_during_a_delivery(owner: Actor) -> None:
    vehicle, driver = await new_vehicle(owner), await new_driver(owner)
    await created(await ship(owner, vehicle, driver))
    record = await created(
        await owner.post(f"/vehicles/{vehicle['id']}/maintenance", {"kind": "other", "title": "X"})
    )
    assert (await owner.post(f"/maintenance/{record['id']}/start")).status_code == 409


async def test_maintenance_creation_is_idempotent(owner: Actor) -> None:
    vehicle = await new_vehicle(owner)
    path, body = f"/vehicles/{vehicle['id']}/maintenance", {"kind": "repair", "title": "Door"}
    headers = {"Idempotency-Key": uuid4().hex}
    first = await owner.post(path, body, headers=headers)
    second = await owner.post(path, body, headers=headers)
    assert first.status_code == second.status_code == 201
    assert first.json()["id"] == second.json()["id"]
    assert second.headers["Idempotent-Replayed"] == "true"
    assert (await owner.get(path)).json()["total"] == 1


async def test_vehicle_activity_covers_everything_that_concerns_it(owner: Actor) -> None:
    vehicle, driver = await new_vehicle(owner), await new_driver(owner)
    await owner.put(f"/vehicles/{vehicle['id']}/driver", {"driver_id": driver["id"]})
    assignment = await created(await ship(owner, vehicle, driver))
    await owner.post(f"/assignments/{assignment['id']}/end")
    await created(await owner.post(f"/vehicles/{vehicle['id']}/device-credentials", {}))
    activity = (await owner.get(f"/vehicles/{vehicle['id']}/activity")).json()
    assert [item["action"] for item in activity["items"]] == [
        "device_credential.issue",
        "assignment.end",
        "assignment.create",
        "driver_vehicle.assign",
        "vehicle.create",
    ]
    assert activity["items"][-1]["actor_user_id"] == str(owner.user_id)
    driven = (await owner.get(f"/drivers/{driver['id']}/activity?page_size=2")).json()
    assert (driven["total"], len(driven["items"])) == (4, 2)


# -- drivers -----------------------------------------------------------------------


async def test_driver_licence_status_and_filters(owner: Actor) -> None:
    today = datetime.now(UTC).date()

    async def licensed(expires: date | None) -> dict[str, Any]:
        return await new_driver(
            owner,
            license_class="C1E",
            license_issuing_country="DE",
            license_expires_on=expires.isoformat() if expires else None,
        )

    drivers = {
        "expired": await licensed(today - timedelta(days=1)),
        "expiring": await licensed(today),
        "valid": await licensed(today + timedelta(days=31)),
        "unknown": await licensed(None),
    }
    for expected, driver in drivers.items():
        assert driver["license_status"] == expected
        assert ids(await owner.get(f"/drivers?license_status={expected}")) == {driver["id"]}
    await owner.patch(
        f"/organizations/{owner.organization_id}/settings", {"license_expiry_warning_days": 60}
    )
    assert ids(await owner.get("/drivers?license_status=expiring")) == {
        drivers["expiring"]["id"],
        drivers["valid"]["id"],
    }
    vehicle = await new_vehicle(owner)
    refused = await ship(owner, vehicle, drivers["expired"])
    assert refused.status_code == 409
    assert "licen" in refused.json()["error"]["message"].lower()
    # The last day of validity still counts, and no expiry date is no obstacle.
    assert (await ship(owner, vehicle, drivers["expiring"])).status_code == 201
    assert (await ship(owner, await new_vehicle(owner), drivers["unknown"])).status_code == 201


async def test_driver_availability_controls_assignment(
    tenants: TenancyHarness, owner: Actor
) -> None:
    assert owner.organization_id is not None
    dispatcher = await tenants.member(owner.organization_id, OrganizationRole.DISPATCHER)
    vehicle, driver = await new_vehicle(owner), await new_driver(owner)
    path = f"/drivers/{driver['id']}"
    away = await dispatcher.patch(f"{path}/availability", {"availability": "on_leave"})
    assert away.json()["availability"] == "on_leave"
    # Availability is all a dispatcher may change about a driver.
    assert (await dispatcher.patch(path, {"full_name": "X"})).status_code == 403
    assert ids(await owner.get("/drivers?availability=on_leave")) == {driver["id"]}
    assert (await ship(owner, vehicle, driver)).status_code == 409
    await dispatcher.patch(f"{path}/availability", {"availability": "available"})
    assert (await ship(owner, vehicle, driver)).status_code == 201


async def test_driver_deactivation(owner: Actor) -> None:
    vehicle, driver = await new_vehicle(owner), await new_driver(owner)
    await owner.put(f"/vehicles/{vehicle['id']}/driver", {"driver_id": driver["id"]})
    assignment = await created(await ship(owner, vehicle, driver))
    path = f"/drivers/{driver['id']}/deactivate"
    assert (await owner.post(path)).status_code == 409
    await owner.post(f"/assignments/{assignment['id']}/end")
    assert (await owner.post(path)).json()["status"] == "inactive"
    assert (await owner.get(f"/vehicles/{vehicle['id']}/overview")).json()["driver"] is None
    assert (await ship(owner, vehicle, driver)).status_code == 409


async def test_driver_input_is_validated(owner: Actor) -> None:
    for invalid in (
        {"email": "not-an-email"},
        {"license_issuing_country": "Germany"},
        {"license_expires_on": "31.12.2027"},
        {"availability": "sleeping"},
        {"date_of_birth": "1990-01-01"},  # not collected on purpose
    ):
        response = await owner.post("/drivers", driver_body(**invalid))
        assert response.status_code == 422, invalid
    driver = await new_driver(owner, email="Driver.One@Example.TEST")
    assert driver["email"] == "driver.one@example.test"
    assert ids(await owner.get("/drivers?q=driver.one")) == {driver["id"]}


async def test_starting_maintenance_and_assigning_cannot_both_win(owner: Actor) -> None:
    for _ in range(5):
        vehicle, driver = await new_vehicle(owner), await new_driver(owner)
        record = await created(
            await owner.post(
                f"/vehicles/{vehicle['id']}/maintenance", {"kind": "repair", "title": "Race"}
            )
        )
        assigned, started = await asyncio.gather(
            ship(owner, vehicle, driver), owner.post(f"/maintenance/{record['id']}/start")
        )
        assert sorted((assigned.status_code, started.status_code)) in ([200, 409], [201, 409])


async def test_a_vehicle_deactivated_during_maintenance_stays_inactive(owner: Actor) -> None:
    vehicle = await new_vehicle(owner)
    record = await created(
        await owner.post(
            f"/vehicles/{vehicle['id']}/maintenance", {"kind": "repair", "title": "Write-off"}
        )
    )
    await owner.post(f"/maintenance/{record['id']}/start")
    assert (await owner.post(f"/vehicles/{vehicle['id']}/deactivate")).status_code == 200
    assert (await owner.post(f"/maintenance/{record['id']}/cancel")).status_code == 200
    assert (await owner.get(f"/vehicles/{vehicle['id']}")).json()["status"] == "inactive"


async def test_setting_inactive_by_status_also_ends_the_pairing(owner: Actor) -> None:
    for resource in ("vehicles", "drivers"):
        vehicle, driver = await new_vehicle(owner), await new_driver(owner)
        await owner.put(f"/vehicles/{vehicle['id']}/driver", {"driver_id": driver["id"]})
        target = vehicle if resource == "vehicles" else driver
        changed = await owner.patch(f"/{resource}/{target['id']}/status", {"status": "inactive"})
        assert changed.status_code == 200
        assert (await owner.get(f"/drivers/{driver['id']}/overview")).json()["vehicle"] is None
