"""Device registry: provisioning, binding, credentials, health and suspicious use."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import update

from app.models import DeviceCredential, GpsTelemetry
from app.security.permissions import OrganizationRole
from tests.integration.tenancy_support import (
    API,
    SERVICE_TOKEN,
    Actor,
    TenancyHarness,
    created,
    vehicle_body,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def owner(tenants: TenancyHarness) -> Actor:
    return await tenants.member(await tenants.organization(), OrganizationRole.OWNER)


async def new_vehicle(owner: Actor) -> dict[str, Any]:
    return await created(await owner.post("/vehicles", vehicle_body()))


async def new_device(owner: Actor, **values: Any) -> dict[str, Any]:
    body = {"serial_number": f"SN-{uuid4().hex[:12]}", "model": "TT-900", **values}
    return await created(await owner.post("/devices", body))


async def provision(owner: Actor, device: dict[str, Any], vehicle: dict[str, Any]) -> Any:
    return await owner.post(f"/devices/{device['id']}/provision", {"vehicle_id": vehicle["id"]})


async def ingest(tenants: TenancyHarness, token: str, vehicle_id: str) -> int:
    response = await tenants.client.post(
        f"{API}/locations",
        headers={"X-Device-Token": token},
        json={
            "event_id": str(uuid4()),
            "vehicle_id": vehicle_id,
            "latitude": 52.5,
            "longitude": 13.4,
            "speed_kmph": 10,
            "recorded_at": datetime.now(UTC).isoformat(),
        },
    )
    return int(response.status_code)


async def test_provisioning_binds_and_issues_a_working_credential_once(
    tenants: TenancyHarness, owner: Actor
) -> None:
    vehicle, device = await new_vehicle(owner), await new_device(owner)
    assert (device["status"], device["vehicle_id"]) == ("active", None)
    result = await provision(owner, device, vehicle)
    body = await created(result)
    assert result.headers["Cache-Control"] == "no-store"
    assert body["device"]["vehicle_id"] == vehicle["id"]
    token = body["credential"]["token"]
    assert await ingest(tenants, token, vehicle["id"]) == 202

    for path in ("", "/credentials", "/health", "/activity"):
        text = (await owner.get(f"/devices/{device['id']}{path}")).text
        assert token not in text and token.split(".")[1] not in text
    listed = (await owner.get(f"/devices/{device['id']}/credentials")).json()
    assert [item["id"] for item in listed] == [body["credential"]["id"]]
    assert listed[0]["device_id"] == device["id"]
    # Visible through the existing per-vehicle endpoint too.
    legacy = (await owner.get(f"/vehicles/{vehicle['id']}/device-credentials")).json()
    assert [item["id"] for item in legacy] == [body["credential"]["id"]]
    assert (await provision(owner, device, vehicle)).status_code == 409
    overview = (await owner.get(f"/vehicles/{vehicle['id']}/overview")).json()
    assert overview["device"]["id"] == device["id"]


async def test_failed_provisioning_leaves_nothing_behind(owner: Actor) -> None:
    vehicle, device = await new_vehicle(owner), await new_device(owner)
    path = f"/devices/{device['id']}/provision"
    too_long = await owner.post(path, {"vehicle_id": vehicle["id"], "expires_in_days": 9999})
    assert too_long.status_code == 400
    assert (await owner.get(f"/devices/{device['id']}")).json()["vehicle_id"] is None


async def test_one_device_per_vehicle_even_concurrently(owner: Actor) -> None:
    vehicle = await new_vehicle(owner)
    devices = [await new_device(owner) for _ in range(4)]
    results = await asyncio.gather(*(provision(owner, device, vehicle) for device in devices))
    assert sorted(response.status_code for response in results) == [201, 409, 409, 409]
    device = await new_device(owner)
    vehicles = [await new_vehicle(owner) for _ in range(3)]
    results = await asyncio.gather(*(provision(owner, device, item) for item in vehicles))
    assert sorted(response.status_code for response in results) == [201, 409, 409]


async def test_unbinding_and_moving_a_device_revokes_its_credentials(
    tenants: TenancyHarness, owner: Actor
) -> None:
    first, second = await new_vehicle(owner), await new_vehicle(owner)
    device = await new_device(owner)
    old = (await created(await provision(owner, device, first)))["credential"]["token"]
    separate = await created(await owner.post(f"/vehicles/{second['id']}/device-credentials", {}))

    assert (await owner.post(f"/devices/{device['id']}/unbind")).json()["vehicle_id"] is None
    assert await ingest(tenants, old, first["id"]) == 401
    assert (await owner.post(f"/devices/{device['id']}/unbind")).status_code == 409
    # Without a vehicle there is nothing a credential could be for.
    assert (await owner.post(f"/devices/{device['id']}/credentials", {})).status_code == 409

    bound = await owner.post(f"/devices/{device['id']}/bind", {"vehicle_id": second["id"]})
    assert bound.json()["vehicle_id"] == second["id"]
    issued = await created(await owner.post(f"/devices/{device['id']}/credentials", {}))
    assert await ingest(tenants, issued["token"], second["id"]) == 202
    assert await ingest(tenants, issued["token"], first["id"]) == 403
    # A credential that never belonged to this device was left alone.
    assert await ingest(tenants, separate["token"], second["id"]) == 202


async def test_rotation_keeps_the_device_link(tenants: TenancyHarness, owner: Actor) -> None:
    vehicle, device = await new_vehicle(owner), await new_device(owner)
    issued = (await created(await provision(owner, device, vehicle)))["credential"]
    rotated = await created(await owner.post(f"/device-credentials/{issued['id']}/rotate", {}))
    assert rotated["device_id"] == device["id"]
    assert await ingest(tenants, issued["token"], vehicle["id"]) == 401
    assert await ingest(tenants, rotated["token"], vehicle["id"]) == 202
    # Issued through the vehicle endpoint, it still belongs to the bound device.
    direct = await created(await owner.post(f"/vehicles/{vehicle['id']}/device-credentials", {}))
    assert direct["device_id"] == device["id"]


async def test_disable_enable_and_retire(tenants: TenancyHarness, owner: Actor) -> None:
    vehicle, device = await new_vehicle(owner), await new_device(owner)
    path = f"/devices/{device['id']}"
    token = (await created(await provision(owner, device, vehicle)))["credential"]["token"]

    disabled = await owner.post(f"{path}/disable", {"reason": "Stolen"})
    assert (disabled.json()["status"], disabled.json()["vehicle_id"]) == (
        "disabled",
        vehicle["id"],
    )
    assert await ingest(tenants, token, vehicle["id"]) == 401
    assert (await owner.post(f"{path}/credentials", {})).status_code == 409
    assert (await owner.post(f"/vehicles/{vehicle['id']}/device-credentials", {})).status_code == (
        409
    )
    assert (await owner.post(f"{path}/enable")).json()["status"] == "active"
    # Enabling never revives an old credential.
    assert await ingest(tenants, token, vehicle["id"]) == 401
    assert (await owner.post(f"{path}/credentials", {})).status_code == 201

    retired = (await owner.post(f"{path}/retire")).json()
    assert (retired["status"], retired["vehicle_id"]) == ("retired", None)
    for action, body in (("enable", None), ("bind", {"vehicle_id": vehicle["id"]})):
        assert (await owner.post(f"{path}/{action}", body)).status_code == 409


async def test_device_registry_validation_and_filters(owner: Actor) -> None:
    vehicle = await new_vehicle(owner)
    bound, spare = await new_device(owner, label="Front"), await new_device(owner, model="X1")
    await provision(owner, bound, vehicle)
    duplicate = await owner.post("/devices", {"serial_number": bound["serial_number"]})
    assert duplicate.status_code == 409
    assert (await owner.post("/devices", {"serial_number": " "})).status_code == 422

    async def found(query: str) -> set[str]:
        return {item["id"] for item in (await owner.get(f"/devices?{query}")).json()["items"]}

    assert await found("bound=true") == {bound["id"]}
    assert await found("bound=false") == {spare["id"]}
    assert await found(f"vehicle_id={vehicle['id']}") == {bound["id"]}
    assert await found("q=front") == {bound["id"]}
    assert await found("status=retired") == set()
    changed = await owner.patch(f"/devices/{spare['id']}", {"firmware_version": "2.1"})
    assert changed.json()["firmware_version"] == "2.1"
    assert (await owner.patch(f"/devices/{spare['id']}", {"status": "retired"})).status_code == 422


async def test_health_follows_last_communication(tenants: TenancyHarness, owner: Actor) -> None:
    vehicle, device = await new_vehicle(owner), await new_device(owner)
    path = f"/devices/{device['id']}/health"
    assert (await owner.get(path)).json()["connectivity"] == "unbound"
    issued = await created(await provision(owner, device, vehicle))
    fresh = (await owner.get(path)).json()
    assert (fresh["connectivity"], fresh["last_communication_at"]) == ("never_connected", None)
    assert fresh["active_credentials"] == 1

    async def last_heard(age: int) -> dict[str, Any]:
        async with tenants.factory() as session:
            await session.execute(
                update(DeviceCredential)
                .where(DeviceCredential.id == UUID(issued["credential"]["id"]))
                .values(last_used_at=datetime.now(UTC) - timedelta(seconds=age))
            )
            await session.commit()
        body: dict[str, Any] = (await owner.get(path)).json()
        return body

    assert (await last_heard(10))["connectivity"] == "online"
    assert (await last_heard(600))["connectivity"] == "stale"
    assert (await last_heard(2000))["connectivity"] == "offline"

    # Persisted telemetry counts too, but not what the vehicle sent before this device.
    now = datetime.now(UTC)

    async def telemetry(received_at: datetime) -> None:
        async with tenants.factory() as session:
            session.add(
                GpsTelemetry(
                    event_id=uuid4(),
                    vehicle_id=UUID(vehicle["id"]),
                    latitude=52,
                    longitude=13,
                    speed_kmh=0,
                    recorded_at=received_at,
                    received_at=received_at,
                )
            )
            await session.commit()

    await telemetry(now - timedelta(days=1))
    before = (await owner.get(path)).json()
    assert before["connectivity"] == "offline"
    assert before["last_gps"] is None
    await telemetry(datetime.now(UTC))
    after = (await owner.get(path)).json()
    assert after["connectivity"] == "online"
    assert after["last_gps"]["is_stale"] is False


async def test_suspicious_authentication_is_reported_per_tenant(
    tenants: TenancyHarness, owner: Actor
) -> None:
    vehicle, other_vehicle = await new_vehicle(owner), await new_vehicle(owner)
    device = await new_device(owner)
    issued = (await created(await provision(owner, device, vehicle)))["credential"]
    await owner.patch(
        f"/organizations/{owner.organization_id}/settings",
        {"suspicious_auth_failure_threshold": 3},
    )
    forged = issued["token"][:-4] + ("AAAA" if issued["token"][-4:] != "AAAA" else "BBBB")
    report = "/devices/suspicious-activity"
    for _ in range(2):
        assert await ingest(tenants, forged, vehicle["id"]) == 401
    assert (await owner.get(report)).json() == []
    # A valid token used for another vehicle counts as well.
    assert await ingest(tenants, issued["token"], other_vehicle["id"]) == 403

    entries = (await owner.get(report)).json()
    assert len(entries) == 1
    entry = entries[0]
    assert (entry["key_id"], entry["device_id"], entry["vehicle_id"]) == (
        issued["key_id"],
        device["id"],
        vehicle["id"],
    )
    assert entry["event_count"] == 3
    assert entry["reasons"] == {"unknown_or_mismatch": 2, "vehicle_mismatch": 1}
    assert forged not in str(entries)
    health = (await owner.get(f"/devices/{device['id']}/health")).json()
    assert (health["suspicious"], health["suspicious_events_24h"]) == (True, 3)

    stranger = await tenants.member(await tenants.organization("Other"), OrganizationRole.OWNER)
    assert (await stranger.get(report)).json() == []


async def test_device_activity_is_complete(owner: Actor) -> None:
    vehicle, device = await new_vehicle(owner), await new_device(owner)
    issued = (await created(await provision(owner, device, vehicle)))["credential"]
    await owner.post(f"/device-credentials/{issued['id']}/revoke", {"reason": "Lost it"})
    await owner.post(f"/devices/{device['id']}/unbind")
    activity = (await owner.get(f"/devices/{device['id']}/activity")).json()
    assert [item["action"] for item in activity["items"]] == [
        "device.unbind",
        "device_credential.revoke",
        "device_credential.issue",
        "device.bind",
        "device.register",
    ]


async def test_credential_history_is_hidden_from_roles_without_credential_access(
    tenants: TenancyHarness, owner: Actor
) -> None:
    assert owner.organization_id is not None
    vehicle, device = await new_vehicle(owner), await new_device(owner)
    issued = (await created(await provision(owner, device, vehicle)))["credential"]
    other = await new_vehicle(owner)
    assert await ingest(tenants, issued["token"], other["id"]) == 403
    analyst = await tenants.member(owner.organization_id, OrganizationRole.ANALYST)
    denied = await analyst.get(f"/vehicles/{other['id']}/activity")
    assert "gps.ingest_denied" in denied.text
    assert issued["key_id"] not in denied.text
    for path in (f"/devices/{device['id']}/activity", f"/vehicles/{vehicle['id']}/activity"):
        assert issued["key_id"] in (await owner.get(path)).text
        seen = await analyst.get(path)
        assert "device.bind" in seen.text
        assert issued["key_id"] not in seen.text


async def test_machine_credentials_cannot_read_the_fleet(
    tenants: TenancyHarness, owner: Actor
) -> None:
    vehicle, device = await new_vehicle(owner), await new_device(owner)
    token = (await created(await provision(owner, device, vehicle)))["credential"]["token"]
    for headers in ({"X-Device-Token": token}, {"X-Service-Token": SERVICE_TOKEN}):
        for path in (
            f"/vehicles/{vehicle['id']}/overview",
            f"/vehicles/{vehicle['id']}/activity",
            f"/devices/{device['id']}",
            "/devices",
        ):
            response = await tenants.client.get(f"{API}{path}", headers=headers)
            assert response.status_code in {401, 403}, (path, headers.keys(), response.text)


async def test_removal_races_never_leave_a_usable_credential(
    tenants: TenancyHarness, owner: Actor
) -> None:
    """Issuing or rotating while the device is removed: whoever wins, it ends revoked."""
    for removal, body in (
        ("unbind", None),
        ("disable", {"reason": "Stolen"}),
        ("retire", None),
    ):
        vehicle, device = await new_vehicle(owner), await new_device(owner)
        issued = (await created(await provision(owner, device, vehicle)))["credential"]
        path = f"/devices/{device['id']}"
        results = await asyncio.gather(
            owner.post(f"{path}/credentials", {}),
            owner.post(f"/device-credentials/{issued['id']}/rotate", {}),
            owner.post(f"{path}/{removal}", body),
        )
        assert results[2].status_code == 200, results[2].text
        assert {response.status_code for response in results[:2]} <= {201, 409}
        statuses = {item["status"] for item in (await owner.get(f"{path}/credentials")).json()}
        assert statuses == {"revoked"}, removal
        for response in results[:2]:
            if response.status_code == 201:
                assert await ingest(tenants, response.json()["token"], vehicle["id"]) == 401


async def test_provisioning_with_an_idempotency_key_issues_once(owner: Actor) -> None:
    vehicle, device = await new_vehicle(owner), await new_device(owner)
    path, body = f"/devices/{device['id']}/provision", {"vehicle_id": vehicle["id"]}
    headers = {"Idempotency-Key": uuid4().hex}
    first = await created(await owner.post(path, body, headers=headers))
    again = await owner.post(path, body, headers=headers)
    assert again.status_code == 409
    error = again.json()["error"]
    assert error["code"] == "idempotency_replay_unavailable"
    assert error["details"]["credential_id"] == first["credential"]["id"]
    assert first["credential"]["token"] not in again.text
    assert len((await owner.get(f"/devices/{device['id']}/credentials")).json()) == 1
