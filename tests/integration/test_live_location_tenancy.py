"""The shared Redis projection never shows one tenant's vehicles to another."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
from redis.asyncio import Redis

from app.api.dependencies import get_live_location_service
from app.repositories.live_location import LiveLocationRepository
from app.schemas.gps import GpsEvent
from app.security.permissions import OrganizationRole, Role
from app.services.live_location import LiveLocationService
from tests.integration.tenancy_support import (
    Actor,
    TenancyHarness,
    created,
    vehicle_body,
)

pytestmark = [pytest.mark.postgres_redis, pytest.mark.asyncio]

NEARBY = "/locations/nearby?latitude=52.52&longitude=13.405&radius=50"


async def _fleet(
    tenants: TenancyHarness, service: LiveLocationService, offsets: list[tuple[float, int]]
) -> tuple[Actor, list[str]]:
    """A new organization whose vehicles are ``offset`` degrees north, ``age`` seconds old."""
    organization_id = await tenants.organization()
    owner = await tenants.member(organization_id, OrganizationRole.OWNER)
    ids = []
    for offset, age in offsets:
        vehicle = await created(await owner.post("/vehicles", vehicle_body()))
        ids.append(str(vehicle["id"]))
        await _report(service, vehicle["id"], 52.52 + offset, age)
    return owner, ids


async def _report(service: LiveLocationService, vehicle_id: Any, lat: float, age: int) -> None:
    now = datetime.now(UTC)
    await service.update_from_event(
        GpsEvent(
            event_id=uuid4(),
            vehicle_id=UUID(str(vehicle_id)),
            latitude=lat,
            longitude=13.405,
            speed_kmph=20,
            heading=None,
            recorded_at=now - timedelta(seconds=age),
        ),
        received_at=now,
    )


def _ids(body: dict[str, Any]) -> list[str]:
    return [item["vehicle_id"] for item in body["items"]]


async def test_every_live_location_read_is_confined_to_the_callers_fleet(
    tenants: TenancyHarness, redis_client: Redis, namespace: str
) -> None:
    repository = LiveLocationRepository(redis_client, prefix=namespace)
    service = LiveLocationService(repository, stale_after_seconds=60)
    tenants.app.dependency_overrides[get_live_location_service] = lambda: service
    mine, my_ids = await _fleet(tenants, service, [(0.03, 0), (0.01, 0), (0.02, 600), (3.0, 0)])
    # The other fleet is closer to the search centre and would crowd out a
    # result that was filtered after the search instead of during it.
    other, other_ids = await _fleet(tenants, service, [(0.001 * i, 0) for i in range(5)])

    listed = (await mine.get("/locations?page_size=3")).json()
    assert (listed["total"], listed["total_pages"], len(listed["items"])) == (4, 2, 3)
    rest = (await mine.get("/locations?page_size=3&page=2")).json()
    # Same deterministic order as the shared index itself.
    keys = await repository.resolve_keys()
    index = [str(member) for member in await redis_client.zrange(keys.geo, 0, -1)]
    assert _ids(listed) + _ids(rest) == [m for m in index if m in my_ids]
    stale = (await mine.get("/locations?is_stale=true")).json()
    assert (stale["total"], _ids(stale)) == (1, [my_ids[2]])

    nearby = (await mine.get(f"{NEARBY}&limit=2")).json()
    assert _ids(nearby) == [my_ids[1], my_ids[2]]
    assert nearby["items"][0]["distance"] == pytest.approx(1.112, abs=0.01)
    assert _ids((await mine.get(f"{NEARBY}&exclude_stale=true")).json()) == [my_ids[1], my_ids[0]]
    assert sorted(_ids((await other.get(NEARBY)).json())) == sorted(other_ids)

    assert (await mine.get(f"/locations/{my_ids[0]}")).status_code == 200
    foreign = await mine.get(f"/locations/{other_ids[0]}")
    missing = await mine.get(f"/locations/{uuid4()}")
    assert foreign.status_code == missing.status_code == 404
    assert foreign.json()["error"]["message"] == missing.json()["error"]["message"]
    assert (await mine.get(f"/locations?vehicle_id={other_ids[0]}")).json()["total"] == 0
    assert (await mine.get(f"/locations?vehicle_id={my_ids[0]}")).json()["total"] == 1

    # A platform role sees the default organization's vehicles only.
    viewer = await tenants.user("viewer", Role.VIEWER)
    assert (await viewer.get(NEARBY)).json()["items"] == []


async def test_an_organization_without_vehicles_sees_an_empty_map(
    tenants: TenancyHarness, redis_client: Redis, namespace: str
) -> None:
    service = LiveLocationService(LiveLocationRepository(redis_client, prefix=namespace))
    tenants.app.dependency_overrides[get_live_location_service] = lambda: service
    await _fleet(tenants, service, [(0.0, 0)])
    owner = await tenants.member(await tenants.organization("Empty"), OrganizationRole.OWNER)
    assert (await owner.get("/locations")).json()["total"] == 0
    assert (await owner.get("/locations?is_stale=false")).json()["total"] == 0
    assert (await owner.get(NEARBY)).json()["items"] == []
