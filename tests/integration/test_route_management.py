"""Managing routes: search, figures, use by shipments, deletion, concurrent editing."""

from __future__ import annotations

import asyncio
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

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

BERLIN = {"name": "Berlin", "latitude": 52.52, "longitude": 13.405}
LEIPZIG = {"name": "Leipzig", "latitude": 51.34, "longitude": 12.37}
MUNICH = {"name": "Munich", "latitude": 48.137, "longitude": 11.575}


@pytest_asyncio.fixture
async def owner(tenants: TenancyHarness) -> Actor:
    return await tenants.member(await tenants.organization(), OrganizationRole.OWNER)


async def route(owner: Actor, name: str = "South run", *stops: dict[str, Any]) -> dict[str, Any]:
    body = {"name": name, "stops": list(stops or (BERLIN, MUNICH))}
    return await created(await owner.post("/routes", body))


async def shipment(owner: Actor) -> dict[str, Any]:
    return await created(await owner.post("/shipments", shipment_body()))


async def test_the_list_can_be_searched_and_shows_the_figures(owner: Actor) -> None:
    south = await route(owner, "South run", BERLIN, LEIPZIG, MUNICH)
    await route(owner, "Harbour 100%")
    page = (await owner.get("/routes?q=south")).json()
    (item,) = page["items"]
    assert item["id"] == south["id"] and item["current"] is None
    assert item["stop_count"] == 3
    assert item["distance_m"] == south["current"]["distance_m"]
    assert item["duration_s"] == south["current"]["duration_s"]
    assert (await owner.get("/routes", params={"q": "100%"})).json()["total"] == 1
    # One route answers the same, and follows the current revision.
    await owner.post(f"/routes/{south['id']}/revisions", {"stops": [BERLIN, LEIPZIG]})
    read = (await owner.get(f"/routes/{south['id']}")).json()
    assert read["stop_count"] == 2
    assert read["distance_m"] == read["current"]["distance_m"] < item["distance_m"]


async def test_a_revision_based_on_an_old_plan_is_refused(owner: Actor) -> None:
    planned = await route(owner)
    path = f"/routes/{planned['id']}/revisions"
    body = {"stops": [BERLIN, LEIPZIG], "based_on_revision": 1}
    results = await asyncio.gather(*(owner.post(path, body) for _ in range(4)))
    assert sorted(response.status_code for response in results) == [201, 409, 409, 409]
    refused = next(response for response in results if response.status_code == 409)
    assert refused.json()["error"]["code"] == "stale_update"
    assert (await owner.get(f"/routes/{planned['id']}")).json()["current_revision"] == 2


async def test_shipments_that_used_a_route(owner: Actor) -> None:
    planned = await route(owner)
    first, second = await shipment(owner), await shipment(owner)
    for item in (first, second):
        assigned = await owner.put(f"/shipments/{item['id']}/route", {"route_id": planned["id"]})
        assert assigned.status_code == 200, assigned.text
    await owner.delete(f"/shipments/{first['id']}/route")
    vehicle = await created(await owner.post("/vehicles", vehicle_body()))
    driver = await created(await owner.post("/drivers", driver_body()))
    await created(
        await owner.post(
            "/assignments",
            {"vehicle_id": vehicle["id"], "driver_id": driver["id"], "shipment_id": second["id"]},
        )
    )
    path = f"/routes/{planned['id']}/shipments"
    page = (await owner.get(path)).json()
    assert [item["shipment"]["id"] for item in page["items"]] == [second["id"], first["id"]]
    now, before = page["items"]
    assert now["shipment"]["reference"] == second["reference"]
    assert now["vehicle"] == {
        "id": vehicle["id"],
        "registration_number": vehicle["registration_number"],
    }
    assert (now["revision"], now["ended_at"]) == (1, None)
    assert before["ended_at"] is not None and before["vehicle"] is None
    assert (await owner.get(f"{path}?active=true")).json()["total"] == 1
    assert (await owner.get(f"/routes/{uuid4()}/shipments")).status_code == 404


async def test_an_unused_route_can_be_deleted(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OrganizationRole.OWNER)
    planned = await route(owner)
    await owner.post(f"/routes/{planned['id']}/revisions", {"stops": [BERLIN, LEIPZIG]})
    path = f"/routes/{planned['id']}"
    assert (await owner.delete(path)).status_code == 204
    assert (await owner.get(path)).status_code == 404
    assert (await owner.delete(path)).status_code == 404
    (event,) = await tenants.audit_events(organization_id, "route.delete")
    assert event.details["name"] == "South run"


async def test_a_route_a_shipment_ever_used_is_kept(owner: Actor) -> None:
    planned, item = await route(owner), await shipment(owner)
    await owner.put(f"/shipments/{item['id']}/route", {"route_id": planned["id"]})
    await owner.delete(f"/shipments/{item['id']}/route")
    refused = await owner.delete(f"/routes/{planned['id']}")
    assert refused.status_code == 409
    assert "deactivate" in refused.json()["error"]["message"].lower()
    assert (await owner.get(f"/routes/{planned['id']}")).status_code == 200


async def test_deleting_and_assigning_cannot_both_win(owner: Actor) -> None:
    for _ in range(6):
        planned, item = await route(owner), await shipment(owner)
        deleted, assigned = await asyncio.gather(
            owner.delete(f"/routes/{planned['id']}"),
            owner.put(f"/shipments/{item['id']}/route", {"route_id": planned["id"]}),
        )
        outcome = (deleted.status_code, assigned.status_code)
        assert outcome in {(204, 404), (204, 409), (409, 200)}, (deleted.text, assigned.text)


async def test_other_organizations_and_readers_cannot_touch_a_route(
    tenants: TenancyHarness,
) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OrganizationRole.OWNER)
    analyst = await tenants.member(organization_id, OrganizationRole.ANALYST)
    stranger = await tenants.member(await tenants.organization(), OrganizationRole.OWNER)
    planned = await route(owner)
    path = f"/routes/{planned['id']}"
    assert (await stranger.get(f"{path}/shipments")).status_code == 404
    assert (await stranger.delete(path)).status_code == 404
    assert (await stranger.get("/routes?q=south")).json()["total"] == 0
    assert (await analyst.get(f"{path}/shipments")).status_code == 200
    assert (await analyst.delete(path)).status_code == 403
    assert (await owner.get(path)).status_code == 200
