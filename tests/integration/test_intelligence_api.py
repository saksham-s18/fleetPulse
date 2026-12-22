"""Route plan and intelligence REST API against the real application and PostgreSQL."""

from typing import Any
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.services.intelligence.config import IntelligenceConfig
from app.services.intelligence.engine import IntelligenceEngine
from tests.integration.intelligence_support import IntelTracker, gps, offset

pytestmark = pytest.mark.integration


def plan(intel: IntelTracker, *, east: float = 20_000, **extra: Any) -> dict[str, Any]:
    origin, destination = intel.anchor, offset(intel.anchor, 0, east)
    return {
        "stops": [
            {"name": "depot", "latitude": origin[0], "longitude": origin[1]},
            {"name": "customer", "latitude": destination[0], "longitude": destination[1]},
        ],
        **extra,
    }


async def create_route(api: httpx.AsyncClient, intel: IntelTracker, **extra: Any) -> dict[str, Any]:
    response = await api.post(
        "/api/v1/routes", json={"name": f"route-{uuid4().hex[:6]}", **plan(intel), **extra}
    )
    assert response.status_code == 201, response.text
    body: dict[str, Any] = response.json()
    intel.route_ids.append(UUID(body["id"]))
    return body


@pytest.mark.asyncio
async def test_route_lifecycle_with_revisions(
    async_api: httpx.AsyncClient, intel: IntelTracker
) -> None:
    route = await create_route(async_api, intel, description="north depot run")
    assert route["current_revision"] == 1 and route["is_active"] is True
    current = route["current"]
    assert current["provider"] == "straight_line" and current["geometry"] is None
    assert 19_900 < current["distance_m"] < 20_100
    assert current["duration_s"] > 0  # computed at the planning speed

    revised = await async_api.post(
        f"/api/v1/routes/{route['id']}/revisions", json=plan(intel, east=25_000)
    )
    assert revised.status_code == 201, revised.text
    assert revised.json()["revision"] == 2
    fetched = (await async_api.get(f"/api/v1/routes/{route['id']}")).json()
    assert fetched["current_revision"] == 2 and fetched["current"]["revision"] == 2
    first = await async_api.get(f"/api/v1/routes/{route['id']}/revisions/1")
    assert first.status_code == 200 and first.json()["distance_m"] == current["distance_m"]
    missing = await async_api.get(f"/api/v1/routes/{route['id']}/revisions/9")
    assert missing.status_code == 404

    renamed = await async_api.patch(
        f"/api/v1/routes/{route['id']}", json={"name": "renamed", "is_active": False}
    )
    assert renamed.status_code == 200 and renamed.json()["is_active"] is False
    listed = await async_api.get("/api/v1/routes", params={"is_active": False, "page_size": 100})
    assert route["id"] in {item["id"] for item in listed.json()["items"]}


@pytest.mark.asyncio
async def test_route_creation_is_idempotent_and_validates_plans(
    async_api: httpx.AsyncClient, intel: IntelTracker
) -> None:
    body = {"name": "idempotent", **plan(intel)}
    headers = {"Idempotency-Key": f"route-{uuid4()}"}
    first = await async_api.post("/api/v1/routes", json=body, headers=headers)
    assert first.status_code == 201, first.text
    intel.route_ids.append(UUID(first.json()["id"]))
    again = await async_api.post("/api/v1/routes", json=body, headers=headers)
    assert again.status_code == 201 and again.json()["id"] == first.json()["id"]
    assert again.headers.get("Idempotent-Replayed") == "true"
    reused = await async_api.post(
        "/api/v1/routes", json={**body, "name": "different"}, headers=headers
    )
    assert reused.status_code == 422

    same_place = plan(intel, east=0)
    coincident = await async_api.post("/api/v1/routes", json={"name": "x", **same_place})
    assert coincident.status_code == 400
    detour = offset(intel.anchor, 30_000, 10_000)
    bad_path = await async_api.post(
        "/api/v1/routes",
        json={
            "name": "misses-the-end",
            **plan(intel),
            "geometry": [list(intel.anchor), list(detour)],
        },
    )
    assert bad_path.status_code == 400
    unknown = await async_api.post("/api/v1/routes", json={**body, "colour": "red"})
    assert unknown.status_code == 422


@pytest.mark.asyncio
async def test_shipment_route_assignment_and_history(
    async_api: httpx.AsyncClient, intel: IntelTracker
) -> None:
    shipment = await intel.shipment()
    route = await create_route(async_api, intel)
    url = f"/api/v1/shipments/{shipment}/route"

    assert (await async_api.get(url)).status_code == 404
    assigned = await async_api.put(url, json={"route_id": route["id"]})
    assert assigned.status_code == 200, assigned.text
    assert assigned.json()["revision"] == 1 and assigned.json()["ended_at"] is None
    # Assigning the same revision again is a no-op.
    again = await async_api.put(url, json={"route_id": route["id"]})
    assert again.json()["id"] == assigned.json()["id"]

    await async_api.post(f"/api/v1/routes/{route['id']}/revisions", json=plan(intel, east=21_000))
    replanned = await async_api.put(url, json={"route_id": route["id"], "revision": 2})
    assert replanned.json()["revision"] == 2
    history = (await async_api.get(f"/api/v1/shipments/{shipment}/route-history")).json()
    assert [item["revision"] for item in history["items"]] == [2, 1]
    assert history["items"][1]["ended_at"] is not None

    assert (await async_api.delete(url)).status_code == 204
    assert (await async_api.get(url)).status_code == 404
    assert (await async_api.delete(url)).status_code == 404
    unknown = await async_api.put(
        f"/api/v1/shipments/{uuid4()}/route", json={"route_id": route["id"]}
    )
    assert unknown.status_code == 404

    await async_api.patch(f"/api/v1/routes/{route['id']}", json={"is_active": False})
    inactive = await async_api.put(url, json={"route_id": route["id"]})
    assert inactive.status_code == 409


@pytest.mark.asyncio
async def test_intelligence_reads(
    async_api: httpx.AsyncClient,
    intel: IntelTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle = await intel.vehicle()
    shipment = await intel.shipment()
    # Nothing evaluated yet: a well-formed "unknown" answer, not a 404.
    empty = await async_api.get(f"/api/v1/shipments/{shipment}/intelligence")
    assert empty.status_code == 200
    assert empty.json()["delay"]["status"] == "unknown"
    assert empty.json()["eta"]["confidence"] == "unknown"

    await intel.assign(vehicle, shipment)
    engine = IntelligenceEngine(
        db_session_factory, IntelligenceConfig.from_settings(Settings(_env_file=None))
    )
    for index in range(4):
        await engine.evaluate(gps(vehicle, intel.anchor, seconds=60 * index, speed=0.0))
    for index in range(6):
        point = offset(intel.anchor, 0, 500 * (index + 1))
        await engine.evaluate(gps(vehicle, point, seconds=240 + 30 * index, speed=60.0))

    body = (await async_api.get(f"/api/v1/shipments/{shipment}/intelligence")).json()
    assert body["vehicle_id"] == str(vehicle)
    assert body["eta"]["eta"] is not None and body["eta"]["explanation"]["factors"]
    assert body["route"]["route_kind"] == "straight_line"
    events = (await async_api.get(f"/api/v1/shipments/{shipment}/intelligence/events")).json()
    assert "shipment.eta.updated" in {item["event_type"] for item in events["items"]}

    vehicle_body = (await async_api.get(f"/api/v1/vehicles/{vehicle}/intelligence")).json()
    assert vehicle_body["state"] == "moving"
    assert vehicle_body["shipment_id"] == str(shipment)
    trip = vehicle_body["current_trip"]
    assert trip["status"] == "active" and trip["distance_m"] > 2000
    trips = (await async_api.get(f"/api/v1/vehicles/{vehicle}/trips")).json()
    assert [item["id"] for item in trips["items"]] == [trip["id"]]
    detail = await async_api.get(f"/api/v1/trips/{trip['id']}")
    assert detail.status_code == 200 and detail.json()["stops"] == []
    stops = await async_api.get(f"/api/v1/vehicles/{vehicle}/stops", params={"prolonged": True})
    assert stops.status_code == 200 and stops.json()["total"] == 0
    filtered = await async_api.get(
        f"/api/v1/vehicles/{vehicle}/intelligence/events",
        params={"event_type": "vehicle.trip_started"},
    )
    assert filtered.json()["total"] == 1
    bad_type = await async_api.get(
        f"/api/v1/vehicles/{vehicle}/intelligence/events", params={"event_type": "nope"}
    )
    assert bad_type.status_code == 422

    for path in (
        f"/api/v1/shipments/{uuid4()}/intelligence",
        f"/api/v1/vehicles/{uuid4()}/intelligence",
        f"/api/v1/vehicles/{uuid4()}/trips",
        f"/api/v1/trips/{uuid4()}",
    ):
        assert (await async_api.get(path)).status_code == 404, path


@pytest.mark.asyncio
async def test_shipment_delivery_window_round_trips_and_is_validated(
    async_api: httpx.AsyncClient, intel: IntelTracker
) -> None:
    payload = {
        "reference": f"WIN-{uuid4().hex[:8]}",
        "origin": {"name": "a", "latitude": 52.5, "longitude": 13.4},
        "destination": {"name": "b", "latitude": 52.4, "longitude": 13.0},
        "earliest_delivery_at": "2026-07-01T08:00:00Z",
        "expected_delivery_at": "2026-07-01T09:00:00Z",
        "latest_delivery_at": "2026-07-01T10:00:00Z",
    }
    created = await async_api.post("/api/v1/shipments", json=payload)
    assert created.status_code == 201, created.text
    shipment_id = created.json()["id"]
    intel.shipment_ids.append(UUID(shipment_id))
    assert created.json()["latest_delivery_at"].startswith("2026-07-01T10:00:00")
    assert created.json()["delivered_at"] is None

    # A partial update is checked against the stored window.
    inverted = await async_api.patch(
        f"/api/v1/shipments/{shipment_id}", json={"earliest_delivery_at": "2026-07-01T11:00:00Z"}
    )
    assert inverted.status_code == 400
    widened = await async_api.patch(
        f"/api/v1/shipments/{shipment_id}", json={"latest_delivery_at": "2026-07-01T12:00:00Z"}
    )
    assert widened.status_code == 200
