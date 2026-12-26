"""Isolation matrix of the fleet-management (M7) routes.

``BY_ID`` is also read by ``test_tenant_isolation.py``, which fails when a
route with a resource id appears in neither matrix.
"""

from typing import Any
from uuid import uuid4

import pytest

from app.security.permissions import ORGANIZATION_ROLE_PERMISSIONS, OrganizationRole, Permission
from tests.integration.tenancy_support import (
    TenancyHarness,
    created,
    driver_body,
    vehicle_body,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

#: (method, path, body, permission the route needs)
ROUTES: list[tuple[str, str, Any, Permission]] = [
    ("GET", "/vehicles/{vehicle_id}/overview", None, Permission.VEHICLE_READ),
    ("GET", "/vehicles/{vehicle_id}/activity", None, Permission.VEHICLE_READ),
    ("POST", "/vehicles/{vehicle_id}/deactivate", None, Permission.VEHICLE_WRITE),
    (
        "PUT",
        "/vehicles/{vehicle_id}/driver",
        {"driver_id": "{driver_id}"},
        Permission.ASSIGNMENT_WRITE,
    ),
    ("DELETE", "/vehicles/{vehicle_id}/driver", None, Permission.ASSIGNMENT_WRITE),
    ("GET", "/vehicles/{vehicle_id}/driver-history", None, Permission.ASSIGNMENT_READ),
    ("GET", "/vehicles/{vehicle_id}/maintenance", None, Permission.VEHICLE_READ),
    (
        "POST",
        "/vehicles/{vehicle_id}/maintenance",
        {"kind": "inspection", "title": "Yearly"},
        Permission.VEHICLE_WRITE,
    ),
    ("GET", "/maintenance/{maintenance_id}", None, Permission.VEHICLE_READ),
    (
        "PATCH",
        "/maintenance/{maintenance_id}",
        {"title": "Taken over"},
        Permission.VEHICLE_WRITE,
    ),
    ("POST", "/maintenance/{maintenance_id}/start", None, Permission.VEHICLE_WRITE),
    ("POST", "/maintenance/{maintenance_id}/complete", None, Permission.VEHICLE_WRITE),
    ("POST", "/maintenance/{maintenance_id}/cancel", None, Permission.VEHICLE_WRITE),
    ("GET", "/drivers/{driver_id}/overview", None, Permission.DRIVER_READ),
    ("GET", "/drivers/{driver_id}/activity", None, Permission.DRIVER_READ),
    ("GET", "/drivers/{driver_id}/vehicle-history", None, Permission.ASSIGNMENT_READ),
    (
        "PATCH",
        "/drivers/{driver_id}/availability",
        {"availability": "on_leave"},
        Permission.DRIVER_AVAILABILITY_WRITE,
    ),
    ("POST", "/drivers/{driver_id}/deactivate", None, Permission.DRIVER_WRITE),
    ("GET", "/devices/{device_id}", None, Permission.DEVICE_READ),
    ("PATCH", "/devices/{device_id}", {"label": "Mine"}, Permission.DEVICE_WRITE),
    ("GET", "/devices/{device_id}/health", None, Permission.DEVICE_READ),
    ("GET", "/devices/{device_id}/activity", None, Permission.DEVICE_READ),
    ("GET", "/devices/{device_id}/credentials", None, Permission.DEVICE_CREDENTIAL_READ),
    ("POST", "/devices/{device_id}/credentials", {}, Permission.DEVICE_CREDENTIAL_MANAGE),
    (
        "POST",
        "/devices/{device_id}/provision",
        {"vehicle_id": "{vehicle_id}"},
        Permission.DEVICE_CREDENTIAL_MANAGE,
    ),
    (
        "POST",
        "/devices/{device_id}/bind",
        {"vehicle_id": "{vehicle_id}"},
        Permission.DEVICE_WRITE,
    ),
    ("POST", "/devices/{device_id}/unbind", None, Permission.DEVICE_WRITE),
    ("POST", "/devices/{device_id}/disable", {"reason": "takeover"}, Permission.DEVICE_WRITE),
    ("POST", "/devices/{device_id}/enable", None, Permission.DEVICE_WRITE),
    ("POST", "/devices/{device_id}/retire", None, Permission.DEVICE_WRITE),
]
BY_ID: list[tuple[str, str, Any]] = [route[:3] for route in ROUTES]


def _fill(value: Any, ids: dict[str, str]) -> Any:
    if isinstance(value, str):
        return value.format(**ids)
    if isinstance(value, dict):
        return {key: _fill(item, ids) for key, item in value.items()}
    return value


async def _fleet(tenants: TenancyHarness) -> tuple[Any, dict[str, str]]:
    owner = await tenants.member(await tenants.organization(), OrganizationRole.OWNER)
    vehicle = await created(await owner.post("/vehicles", vehicle_body()))
    driver = await created(await owner.post("/drivers", driver_body()))
    device = await created(await owner.post("/devices", {"serial_number": uuid4().hex}))
    maintenance = await created(
        await owner.post(
            f"/vehicles/{vehicle['id']}/maintenance", {"kind": "repair", "title": "Brakes"}
        )
    )
    return owner, {
        "vehicle_id": vehicle["id"],
        "driver_id": driver["id"],
        "device_id": device["id"],
        "maintenance_id": maintenance["id"],
    }


async def test_every_fleet_route_hides_another_tenants_resource(tenants: TenancyHarness) -> None:
    owner, ids = await _fleet(tenants)
    intruder, _ = await _fleet(tenants)
    before = [
        (await owner.get(path)).json()
        for path in (
            f"/vehicles/{ids['vehicle_id']}/overview",
            f"/drivers/{ids['driver_id']}/overview",
            f"/devices/{ids['device_id']}",
        )
    ]
    for method, path, body, _permission in ROUTES:
        foreign = await intruder.request(method, _fill(path, ids), json=_fill(body, ids))
        unknown = {key: str(uuid4()) for key in ids}
        missing = await intruder.request(method, _fill(path, unknown), json=_fill(body, unknown))
        assert foreign.status_code == missing.status_code == 404, (path, foreign.text, missing.text)
        assert foreign.json()["error"]["message"] == missing.json()["error"]["message"], path
    after = [
        (await owner.get(path)).json()
        for path in (
            f"/vehicles/{ids['vehicle_id']}/overview",
            f"/drivers/{ids['driver_id']}/overview",
            f"/devices/{ids['device_id']}",
        )
    ]
    assert after == before


async def test_foreign_ids_in_request_bodies_are_not_found(tenants: TenancyHarness) -> None:
    _owner, theirs = await _fleet(tenants)
    intruder, mine = await _fleet(tenants)
    for method, path, body in (
        ("PUT", f"/vehicles/{mine['vehicle_id']}/driver", {"driver_id": theirs["driver_id"]}),
        ("POST", f"/devices/{mine['device_id']}/bind", {"vehicle_id": theirs["vehicle_id"]}),
        ("POST", f"/devices/{mine['device_id']}/provision", {"vehicle_id": theirs["vehicle_id"]}),
    ):
        assert (await intruder.request(method, path, json=body)).status_code == 404, path
    devices = (await intruder.get("/devices")).json()
    assert [item["id"] for item in devices["items"]] == [mine["device_id"]]


async def test_fleet_routes_enforce_the_permission_matrix(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    collection: list[tuple[str, str, Any, Permission]] = [
        ("GET", "/devices", None, Permission.DEVICE_READ),
        ("GET", "/devices/suspicious-activity", None, Permission.DEVICE_CREDENTIAL_READ),
        ("POST", "/devices", {}, Permission.DEVICE_WRITE),
        ("GET", "/maintenance", None, Permission.VEHICLE_READ),
        ("GET", "/maintenance/summary", None, Permission.VEHICLE_READ),
    ]
    for role, permissions in ORGANIZATION_ROLE_PERMISSIONS.items():
        actor = await tenants.member(organization_id, role)
        for method, path, body, permission in [*collection, *ROUTES]:
            ids = dict.fromkeys(
                ("vehicle_id", "driver_id", "device_id", "maintenance_id"), str(uuid4())
            )
            response = await actor.request(method, _fill(path, ids), json=_fill(body, ids))
            assert (response.status_code != 403) is (permission in permissions), (
                role,
                method,
                path,
                response.text,
            )
