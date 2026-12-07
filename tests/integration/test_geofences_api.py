"""Geofence REST API against the real application and PostgreSQL."""

from typing import Any
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest

from app.models.enums import ZoneState
from app.services.geofence_evaluation import GeofenceEvaluator
from tests.integration.geo_support import GeoTracker, make_event, offset

pytestmark = pytest.mark.integration


def circle_payload(geo: GeoTracker, **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "name": f"zone-{uuid4().hex[:8]}",
        "shape": "circle",
        "center_latitude": geo.anchor[0],
        "center_longitude": geo.anchor[1],
        "radius_meters": 500,
    }
    payload.update(overrides)
    return payload


def square(geo: GeoTracker, half_side: float = 500) -> list[dict[str, float]]:
    corners = [
        offset(geo.anchor, half_side, -half_side),
        offset(geo.anchor, half_side, half_side),
        offset(geo.anchor, -half_side, half_side),
        offset(geo.anchor, -half_side, -half_side),
    ]
    return [{"latitude": lat, "longitude": lon} for lat, lon in corners]


async def create(
    api: httpx.AsyncClient, geo: GeoTracker, payload: dict[str, Any]
) -> dict[str, Any]:
    response = await api.post("/api/v1/geofences", json=payload)
    assert response.status_code == 201, response.text
    body: dict[str, Any] = response.json()
    geo.geofence_ids.append(UUID(body["id"]))
    return body


@pytest.mark.asyncio
async def test_create_and_get_a_circle(async_api: httpx.AsyncClient, geo: GeoTracker) -> None:
    body = await create(async_api, geo, circle_payload(geo, dwell_seconds=45, description="depot"))

    assert body["shape"] == "circle" and body["is_active"] is True
    assert body["radius_meters"] == 500 and body["vertices"] is None
    assert body["vehicle_id"] is None  # fleet-wide
    assert body["dwell_seconds"] == 45 and body["description"] == "depot"
    assert body["deactivated_at"] is None
    fetched = await async_api.get(f"/api/v1/geofences/{body['id']}")
    assert fetched.status_code == 200 and fetched.json() == body


@pytest.mark.asyncio
async def test_create_a_polygon_drops_the_closing_vertex(
    async_api: httpx.AsyncClient, geo: GeoTracker
) -> None:
    ring = square(geo)
    body = await create(
        async_api,
        geo,
        {"name": "closed ring", "shape": "polygon", "vertices": [*ring, ring[0]]},
    )

    assert body["shape"] == "polygon" and len(body["vertices"]) == 4
    assert body["center_latitude"] is None and body["radius_meters"] is None


@pytest.mark.asyncio
async def test_a_geofence_can_be_bound_to_a_vehicle(
    async_api: httpx.AsyncClient, geo: GeoTracker
) -> None:
    vehicle_id = await geo.vehicle()

    body = await create(async_api, geo, circle_payload(geo, vehicle_id=str(vehicle_id)))

    assert body["vehicle_id"] == str(vehicle_id)
    missing = await async_api.post(
        "/api/v1/geofences", json=circle_payload(geo, vehicle_id=str(uuid4()))
    )
    assert missing.status_code == 404 and missing.json()["error"]["code"] == "not_found"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mutation",
    [
        {"radius_meters": None},  # circle without radius
        {"center_latitude": None},
        {"radius_meters": 0},
        {"radius_meters": -5},
        {"radius_meters": 500_001},
        {"radius_meters": "wide"},
        {"center_latitude": 91},
        {"center_longitude": -181},
        {"vertices": [{"latitude": 0, "longitude": 0}] * 3},  # circle with vertices
        {"dwell_seconds": -1},
        {"dwell_seconds": 86_401},
        {"name": ""},
        {"name": "x" * 121},
        {"shape": "triangle"},
        {"surprise": True},
    ],
    ids=lambda m: ",".join(f"{k}={str(v)[:12]}" for k, v in m.items()),
)
async def test_invalid_circles_are_rejected(
    async_api: httpx.AsyncClient, geo: GeoTracker, mutation: dict[str, Any]
) -> None:
    response = await async_api.post("/api/v1/geofences", json=circle_payload(geo, **mutation))

    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("vertices", "extra"),
    [
        (None, {}),
        ([{"latitude": 0, "longitude": 0}, {"latitude": 1, "longitude": 1}], {}),  # 2 vertices
        (  # bow-tie
            [
                {"latitude": 0, "longitude": 0},
                {"latitude": 10, "longitude": 10},
                {"latitude": 0, "longitude": 10},
                {"latitude": 10, "longitude": 0},
            ],
            {},
        ),
        (  # collinear
            [{"latitude": i, "longitude": i} for i in range(4)],
            {},
        ),
        (  # antimeridian
            [
                {"latitude": 0, "longitude": 170},
                {"latitude": 0, "longitude": -170},
                {"latitude": 5, "longitude": 180},
            ],
            {},
        ),
        ("square", {"radius_meters": 100}),  # polygon with a radius
        ("square", {"center_latitude": 1.0}),
        ([{"latitude": 95, "longitude": 0}] * 3, {}),
    ],
    ids=["none", "two", "bowtie", "collinear", "antimeridian", "radius", "center", "latitude"],
)
async def test_invalid_polygons_are_rejected(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    vertices: Any,
    extra: dict[str, Any],
) -> None:
    payload: dict[str, Any] = {"name": "bad", "shape": "polygon", **extra}
    if vertices == "square":
        payload["vertices"] = square(geo)
    elif vertices is not None:
        payload["vertices"] = vertices

    response = await async_api.post("/api/v1/geofences", json=payload)

    assert response.status_code == 422, response.text


@pytest.mark.asyncio
async def test_too_many_vertices_are_rejected(
    async_api: httpx.AsyncClient, geo: GeoTracker
) -> None:
    import math

    ring = [
        {
            "latitude": geo.anchor[0] + 0.01 * math.sin(2 * math.pi * i / 250),
            "longitude": geo.anchor[1] + 0.01 * math.cos(2 * math.pi * i / 250),
        }
        for i in range(250)
    ]
    response = await async_api.post(
        "/api/v1/geofences", json={"name": "round", "shape": "polygon", "vertices": ring}
    )
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_listing_paginates_and_filters(async_api: httpx.AsyncClient, geo: GeoTracker) -> None:
    vehicle_id = await geo.vehicle()
    first = await create(async_api, geo, circle_payload(geo, vehicle_id=str(vehicle_id)))
    second = await create(async_api, geo, circle_payload(geo, vehicle_id=str(vehicle_id)))
    polygon = await create(
        async_api,
        geo,
        {
            "name": "poly",
            "shape": "polygon",
            "vertices": square(geo),
            "vehicle_id": str(vehicle_id),
        },
    )
    assert (await async_api.post(f"/api/v1/geofences/{first['id']}/deactivate")).status_code == 200

    by_vehicle = (
        await async_api.get("/api/v1/geofences", params={"vehicle_id": str(vehicle_id)})
    ).json()
    assert by_vehicle["total"] == 3
    assert [item["id"] for item in by_vehicle["items"]] == [
        polygon["id"],
        second["id"],
        first["id"],
    ]  # newest first

    page = (
        await async_api.get(
            "/api/v1/geofences", params={"vehicle_id": str(vehicle_id), "page_size": 2, "page": 2}
        )
    ).json()
    assert page["pages"] == 2 and [item["id"] for item in page["items"]] == [first["id"]]

    inactive = (
        await async_api.get(
            "/api/v1/geofences", params={"vehicle_id": str(vehicle_id), "is_active": "false"}
        )
    ).json()
    assert [item["id"] for item in inactive["items"]] == [first["id"]]
    polygons = (
        await async_api.get(
            "/api/v1/geofences", params={"vehicle_id": str(vehicle_id), "shape": "polygon"}
        )
    ).json()
    assert [item["id"] for item in polygons["items"]] == [polygon["id"]]

    for params in ({"page": 0}, {"page_size": 101}, {"shape": "blob"}, {"vehicle_id": "x"}):
        assert (await async_api.get("/api/v1/geofences", params=params)).status_code == 422


@pytest.mark.asyncio
async def test_partial_updates(async_api: httpx.AsyncClient, geo: GeoTracker) -> None:
    vehicle_id = await geo.vehicle()
    body = await create(async_api, geo, circle_payload(geo, vehicle_id=str(vehicle_id)))
    url = f"/api/v1/geofences/{body['id']}"

    renamed = await async_api.patch(url, json={"name": "renamed", "dwell_seconds": 12})
    assert renamed.status_code == 200
    assert renamed.json()["name"] == "renamed" and renamed.json()["dwell_seconds"] == 12
    assert renamed.json()["radius_meters"] == 500  # untouched

    fleet_wide = await async_api.patch(url, json={"vehicle_id": None})
    assert fleet_wide.json()["vehicle_id"] is None  # explicit null = fleet-wide

    cleared = await async_api.patch(url, json={"description": None})
    assert cleared.json()["description"] is None

    to_polygon = await async_api.patch(url, json={"shape": "polygon", "vertices": square(geo)})
    assert to_polygon.status_code == 200
    assert to_polygon.json()["shape"] == "polygon"
    assert to_polygon.json()["radius_meters"] is None and len(to_polygon.json()["vertices"]) == 4

    for bad in (
        {"radius_meters": 10},  # geometry without shape
        {"shape": "circle"},  # shape without geometry
        {"shape": "polygon", "vertices": square(geo)[:2]},
        {"name": None},
        {"name": ""},
        {"dwell_seconds": None},
        {"dwell_seconds": 100_000},
        {"unknown": 1},
    ):
        response = await async_api.patch(url, json=bad)
        assert response.status_code == 422, (bad, response.text)
    assert (await async_api.patch(url, json={"vehicle_id": str(uuid4())})).status_code == 404
    assert (
        await async_api.patch(f"/api/v1/geofences/{uuid4()}", json={"name": "x"})
    ).status_code == 404


@pytest.mark.asyncio
async def test_deactivate_activate_and_delete(
    async_api: httpx.AsyncClient, geo: GeoTracker
) -> None:
    body = await create(async_api, geo, circle_payload(geo))
    url = f"/api/v1/geofences/{body['id']}"

    off = await async_api.post(f"{url}/deactivate")
    assert off.status_code == 200 and off.json()["is_active"] is False
    stamp = off.json()["deactivated_at"]
    assert stamp is not None
    again = await async_api.post(f"{url}/deactivate")  # idempotent: nothing changes
    assert again.json()["deactivated_at"] == stamp

    on = await async_api.post(f"{url}/activate")
    assert on.json()["is_active"] is True and on.json()["deactivated_at"] is None
    assert (await async_api.post(f"{url}/activate")).status_code == 200  # idempotent

    assert (await async_api.delete(url)).status_code == 204
    assert (await async_api.get(url)).status_code == 404
    assert (await async_api.delete(url)).status_code == 404
    assert (await async_api.post(f"{url}/deactivate")).status_code == 404


@pytest.mark.asyncio
async def test_vehicle_states_can_be_listed_and_filtered(
    async_api: httpx.AsyncClient, geo: GeoTracker, db_session_factory: Any
) -> None:
    zone = await create(async_api, geo, circle_payload(geo))
    inside_vehicle, outside_vehicle = await geo.vehicle(), await geo.vehicle()
    evaluator = GeofenceEvaluator(db_session_factory, cache_ttl_seconds=0)
    await evaluator.evaluate(make_event(inside_vehicle, offset(geo.anchor, 0, 10), seconds=0))
    await evaluator.evaluate(make_event(outside_vehicle, offset(geo.anchor, 0, 9000), seconds=0))

    everyone = (await async_api.get(f"/api/v1/geofences/{zone['id']}/vehicles")).json()
    assert everyone["total"] == 2
    inside = (
        await async_api.get(
            f"/api/v1/geofences/{zone['id']}/vehicles", params={"state": ZoneState.INSIDE.value}
        )
    ).json()
    assert [item["vehicle_id"] for item in inside["items"]] == [str(inside_vehicle)]
    assert inside["items"][0]["zone_state"] == "inside"
    assert (await async_api.get(f"/api/v1/geofences/{uuid4()}/vehicles")).status_code == 404
