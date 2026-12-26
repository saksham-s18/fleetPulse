"""Maintenance of the whole fleet: list, filters, counts, and changing a record."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
import pytest_asyncio

from app.security.permissions import OrganizationRole
from tests.integration.tenancy_support import Actor, TenancyHarness, created, vehicle_body

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@pytest_asyncio.fixture
async def owner(tenants: TenancyHarness) -> Actor:
    return await tenants.member(await tenants.organization(), OrganizationRole.OWNER)


async def vehicle(owner: Actor, **values: Any) -> dict[str, Any]:
    return await created(await owner.post("/vehicles", vehicle_body(**values)))


async def schedule(
    owner: Actor, vehicle: dict[str, Any], title: str, days: float | None = None, **values: Any
) -> dict[str, Any]:
    body: dict[str, Any] = {"kind": "inspection", "title": title, **values}
    if days is not None:
        body["scheduled_for"] = (datetime.now(UTC) + timedelta(days=days)).isoformat()
    return await created(await owner.post(f"/vehicles/{vehicle['id']}/maintenance", body))


async def titles(owner: Actor, query: str = "") -> list[str]:
    response = await owner.get(f"/maintenance{query}")
    assert response.status_code == 200, response.text
    return [item["title"] for item in response.json()["items"]]


@pytest_asyncio.fixture
async def workshop(owner: Actor) -> dict[str, dict[str, Any]]:
    """Work in every state, on two vehicles."""
    truck, van = await vehicle(owner, vehicle_type="truck"), await vehicle(owner)
    records = {
        "overdue": await schedule(owner, truck, "Overdue brakes", -2, kind="repair"),
        "soon": await schedule(owner, van, "Soon oil", 1),
        "later": await schedule(owner, truck, "Later tyres", 40),
        "undated": await schedule(owner, van, "Undated wipers"),
        "running": await schedule(owner, van, "Running clutch", -5),
        "done": await schedule(owner, truck, "Done lights", -9),
        "cancelled": await schedule(owner, truck, "Cancelled paint", -9),
    }
    for path in (
        f"/maintenance/{records['done']['id']}/start",
        f"/maintenance/{records['done']['id']}/complete",
        f"/maintenance/{records['cancelled']['id']}/cancel",
        f"/maintenance/{records['running']['id']}/start",
    ):
        assert (await owner.post(path)).status_code == 200, path
    return {"truck": truck, "van": van, **records}


async def test_the_fleet_list_names_the_vehicle_and_says_what_is_due(
    owner: Actor, workshop: dict[str, dict[str, Any]]
) -> None:
    page = (await owner.get("/maintenance")).json()
    assert page["total"] == 7
    by_title = {item["title"]: item for item in page["items"]}
    assert {title: item["due"] for title, item in by_title.items()} == {
        "Overdue brakes": "overdue",
        "Soon oil": "due_soon",
        "Later tyres": "later",
        "Undated wipers": "undated",
        # Work that was started or finished is no longer due.
        "Running clutch": None,
        "Done lights": None,
        "Cancelled paint": None,
    }
    assert by_title["Soon oil"]["vehicle"] == {
        key: workshop["van"][key] for key in ("id", "registration_number", "vehicle_type")
    } | {"status": "maintenance"}


async def test_filters_order_and_paging(owner: Actor, workshop: dict[str, dict[str, Any]]) -> None:
    # Planned work: what is due first comes first, undated work last.
    assert await titles(owner, "?status=scheduled") == [
        "Overdue brakes",
        "Soon oil",
        "Later tyres",
        "Undated wipers",
    ]
    assert await titles(owner, "?due=overdue") == ["Overdue brakes"]
    assert await titles(owner, "?due=due_soon") == ["Soon oil"]
    assert await titles(owner, "?due=later") == ["Later tyres"]
    assert await titles(owner, "?due=undated") == ["Undated wipers"]
    # The service history: the last finished first.
    history = "?status=completed&status=cancelled&sort=finished"
    assert await titles(owner, history) == ["Cancelled paint", "Done lights"]
    truck = f"?vehicle_id={workshop['truck']['id']}&status=scheduled"
    assert await titles(owner, truck) == ["Overdue brakes", "Later tyres"]
    assert await titles(owner, "?kind=repair") == ["Overdue brakes"]
    assert await titles(owner, "?q=OIL") == ["Soon oil"]
    registration = workshop["van"]["registration_number"].lower()
    assert set(await titles(owner, f"?q={registration}")) == {
        "Soon oil",
        "Undated wipers",
        "Running clutch",
    }
    assert await titles(owner, "?q=%25") == []
    second = (await owner.get("/maintenance?status=scheduled&page=2&page_size=3")).json()
    assert (second["total"], [item["title"] for item in second["items"]]) == (4, ["Undated wipers"])
    for invalid in ("?due=whenever", "?status=lost", "?page_size=101", "?q="):
        assert (await owner.get(f"/maintenance{invalid}")).status_code == 422, invalid


async def test_the_summary_counts_the_same_things(
    owner: Actor, workshop: dict[str, dict[str, Any]]
) -> None:
    summary = (await owner.get("/maintenance/summary")).json()
    assert summary == {
        "overdue": 1,
        "due_soon": 1,
        "later": 1,
        "undated": 1,
        "in_progress": 1,
        "due_within_days": 3,
    }


async def test_other_organizations_see_and_change_nothing(
    tenants: TenancyHarness, workshop: dict[str, dict[str, Any]]
) -> None:
    stranger = await tenants.member(await tenants.organization(), OrganizationRole.OWNER)
    path = f"/maintenance/{workshop['soon']['id']}"
    assert (await stranger.get("/maintenance")).json()["total"] == 0
    assert (await stranger.get(f"/maintenance?vehicle_id={workshop['van']['id']}")).json()[
        "total"
    ] == 0
    counts = (await stranger.get("/maintenance/summary")).json()
    assert {key: value for key, value in counts.items() if value} == {"due_within_days": 3}
    assert (await stranger.get(path)).status_code == 404
    assert (await stranger.patch(path, {"title": "Mine"})).status_code == 404


async def test_planned_work_can_be_changed_and_moved(owner: Actor) -> None:
    record = await schedule(owner, await vehicle(owner), "Oil", 1)
    path = f"/maintenance/{record['id']}"
    moved_to = datetime.now(UTC) + timedelta(days=30)
    changed = await owner.patch(
        path,
        {
            "title": "Oil and filter",
            "kind": "repair",
            "notes": "Bring the filter",
            "scheduled_for": moved_to.isoformat(),
        },
    )
    assert changed.status_code == 200, changed.text
    read = (await owner.get(path)).json()
    assert read == changed.json()
    assert (read["title"], read["kind"], read["notes"]) == (
        "Oil and filter",
        "repair",
        "Bring the filter",
    )
    assert datetime.fromisoformat(read["scheduled_for"]) == moved_to
    assert read["due"] == "later"
    # An explicit null takes the date away; leaving it out does not.
    assert (await owner.patch(path, {"title": "Oil"})).json()["scheduled_for"] is not None
    assert (await owner.patch(path, {"scheduled_for": None})).json()["due"] == "undated"
    for invalid in ({}, {"title": None}, {"title": ""}, {"kind": None}, {"status": "completed"}):
        assert (await owner.patch(path, invalid)).status_code == 422, invalid


async def test_started_work_keeps_its_date_and_finished_work_is_history(owner: Actor) -> None:
    record = await schedule(owner, await vehicle(owner), "Clutch", 1)
    path = f"/maintenance/{record['id']}"
    await owner.post(f"{path}/start")
    assert (await owner.patch(path, {"notes": "Parts ordered"})).status_code == 200
    assert (await owner.patch(path, {"scheduled_for": None})).status_code == 409
    await owner.post(f"{path}/complete")
    assert (await owner.patch(path, {"notes": "Rewritten"})).status_code == 409
    assert (await owner.get(path)).json()["notes"] == "Parts ordered"


async def test_a_change_based_on_an_old_state_is_refused(owner: Actor) -> None:
    record = await schedule(owner, await vehicle(owner), "Oil", 1)
    path = f"/maintenance/{record['id']}"
    seen = record["updated_at"]
    results = await asyncio.gather(
        *(
            owner.patch(path, {"title": f"Oil {index}", "expected_updated_at": seen})
            for index in range(4)
        )
    )
    assert sorted(response.status_code for response in results) == [200, 409, 409, 409]
    refused = next(response for response in results if response.status_code == 409)
    assert refused.json()["error"]["code"] == "stale_update"
    latest = (await owner.get(path)).json()
    again = await owner.patch(
        path, {"title": "Oil again", "expected_updated_at": latest["updated_at"]}
    )
    assert again.status_code == 200


async def test_changes_are_audited(tenants: TenancyHarness) -> None:
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OrganizationRole.OWNER)
    record = await schedule(owner, await vehicle(owner), "Oil", 1)
    await owner.patch(f"/maintenance/{record['id']}", {"title": "Oil and filter"})
    (event,) = await tenants.audit_events(organization_id, "maintenance.update")
    assert event.resource_id == record["id"]
    assert event.actor_user_id == owner.user_id
    assert event.details["fields"] == ["title"]


async def test_an_unknown_record_is_not_found(owner: Actor) -> None:
    assert (await owner.get(f"/maintenance/{uuid4()}")).status_code == 404
