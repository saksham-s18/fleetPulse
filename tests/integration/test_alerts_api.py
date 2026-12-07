"""Alert REST API against the real application and PostgreSQL."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.enums import AlertSeverity, AlertType
from app.repositories.alert import AlertRepository, NewAlert
from tests.integration.geo_support import BASE, GeoTracker

pytestmark = pytest.mark.integration


async def raise_alert(
    factory: async_sessionmaker[AsyncSession],
    vehicle_id: UUID,
    *,
    type: AlertType = AlertType.GEOFENCE_ENTER,
    severity: AlertSeverity = AlertSeverity.INFO,
    shipment_id: UUID | None = None,
    geofence_id: UUID | None = None,
) -> UUID:
    async with factory() as session:
        created = await AlertRepository(session).create_if_absent(
            NewAlert(
                type=type,
                severity=severity,
                vehicle_id=vehicle_id,
                shipment_id=shipment_id,
                geofence_id=geofence_id,
                dedupe_key=f"test:{uuid4()}",
                title="title",
                message="message",
                occurred_at=BASE,
                details={"k": "v"},
            )
        )
        await session.commit()
    assert created is not None
    await asyncio.sleep(0.01)  # distinct created_at values, so ordering is deterministic
    return created


@pytest.mark.asyncio
async def test_get_returns_the_alert_with_its_initial_history(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle()
    shipment_id = await geo.shipment(geo.anchor, geo.anchor)
    alert_id = await raise_alert(
        db_session_factory,
        vehicle_id,
        severity=AlertSeverity.WARNING,
        shipment_id=shipment_id,
        geofence_id=zone.id,
    )

    response = await async_api.get(f"/api/v1/alerts/{alert_id}")

    assert response.status_code == 200
    body = response.json()
    assert body["id"] == str(alert_id)
    assert body["type"] == "GEOFENCE_ENTER" and body["severity"] == "warning"
    assert body["status"] == "open"
    assert body["vehicle_id"] == str(vehicle_id)
    assert body["shipment_id"] == str(shipment_id) and body["geofence_id"] == str(zone.id)
    assert body["details"] == {"k": "v"}
    assert body["acknowledged_at"] is None and body["resolved_at"] is None
    assert [(h["from_status"], h["to_status"], h["actor"]) for h in body["history"]] == [
        (None, "open", "system")
    ]


@pytest.mark.asyncio
async def test_unknown_or_malformed_ids(async_api: httpx.AsyncClient) -> None:
    missing = await async_api.get(f"/api/v1/alerts/{uuid4()}")
    assert missing.status_code == 404 and missing.json()["error"]["code"] == "not_found"
    for action in ("acknowledge", "resolve"):
        response = await async_api.post(f"/api/v1/alerts/{uuid4()}/{action}")
        assert response.status_code == 404, action
    malformed = await async_api.get("/api/v1/alerts/not-a-uuid")
    assert malformed.status_code == 422 and malformed.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_acknowledge_then_resolve_records_the_history(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    alert_id = await raise_alert(db_session_factory, await geo.vehicle())
    url = f"/api/v1/alerts/{alert_id}"

    acknowledged = await async_api.post(
        f"{url}/acknowledge", json={"actor": "dispatcher-1", "note": "looking"}
    )
    assert acknowledged.status_code == 200
    body = acknowledged.json()
    assert body["status"] == "acknowledged"
    assert body["acknowledged_by"] == "dispatcher-1" and body["acknowledged_at"] is not None
    assert body["resolved_at"] is None

    resolved = await async_api.post(
        f"{url}/resolve", json={"actor": "dispatcher-2", "note": "done"}
    )
    assert resolved.status_code == 200
    body = resolved.json()
    assert body["status"] == "resolved" and body["resolved_by"] == "dispatcher-2"
    assert body["resolution_note"] == "done" and body["resolved_at"] is not None
    assert [(h["from_status"], h["to_status"], h["actor"]) for h in body["history"]] == [
        (None, "open", "system"),
        ("open", "acknowledged", "dispatcher-1"),
        ("acknowledged", "resolved", "dispatcher-2"),
    ]
    assert body["history"][1]["note"] == "looking"


@pytest.mark.asyncio
async def test_an_open_alert_can_be_resolved_directly_with_default_actor(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    alert_id = await raise_alert(db_session_factory, await geo.vehicle())

    response = await async_api.post(f"/api/v1/alerts/{alert_id}/resolve")  # no body at all

    body = response.json()
    assert response.status_code == 200 and body["status"] == "resolved"
    assert body["resolved_by"] == "api" and body["acknowledged_at"] is None
    assert [h["to_status"] for h in body["history"]] == ["open", "resolved"]


@pytest.mark.asyncio
async def test_repeating_a_transition_changes_nothing(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    alert_id = await raise_alert(db_session_factory, await geo.vehicle())
    url = f"/api/v1/alerts/{alert_id}"

    first = (await async_api.post(f"{url}/acknowledge", json={"actor": "a"})).json()
    again = await async_api.post(f"{url}/acknowledge", json={"actor": "someone-else"})
    assert again.status_code == 200
    assert again.json() == first  # same actor, same timestamp, same history

    resolved = (await async_api.post(f"{url}/resolve", json={"actor": "a", "note": "x"})).json()
    repeat = await async_api.post(f"{url}/resolve", json={"actor": "b", "note": "y"})
    assert repeat.status_code == 200 and repeat.json() == resolved
    assert len(repeat.json()["history"]) == 3


@pytest.mark.asyncio
async def test_acknowledging_a_resolved_alert_is_a_conflict(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    alert_id = await raise_alert(db_session_factory, await geo.vehicle())
    url = f"/api/v1/alerts/{alert_id}"
    await async_api.post(f"{url}/resolve")

    response = await async_api.post(f"{url}/acknowledge")

    assert response.status_code == 409 and response.json()["error"]["code"] == "conflict"
    assert (await async_api.get(url)).json()["status"] == "resolved"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body",
    [
        {"actor": ""},
        {"actor": "x" * 101},
        {"note": "n" * 501},
        {"actor": 5},
        {"unknown": "field"},
    ],
    ids=["empty-actor", "long-actor", "long-note", "int-actor", "unknown-field"],
)
async def test_invalid_actions_are_rejected_without_changing_the_alert(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
    body: dict[str, Any],
) -> None:
    alert_id = await raise_alert(db_session_factory, await geo.vehicle())

    for action in ("acknowledge", "resolve"):
        response = await async_api.post(f"/api/v1/alerts/{alert_id}/{action}", json=body)
        assert response.status_code == 422, (action, response.text)
    assert (await async_api.get(f"/api/v1/alerts/{alert_id}")).json()["status"] == "open"


@pytest.mark.asyncio
async def test_concurrent_acknowledgements_record_one_transition(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    alert_id = await raise_alert(db_session_factory, await geo.vehicle())

    responses = await asyncio.gather(
        *(
            async_api.post(f"/api/v1/alerts/{alert_id}/acknowledge", json={"actor": f"op-{i}"})
            for i in range(6)
        )
    )

    assert {response.status_code for response in responses} == {200}
    detail = (await async_api.get(f"/api/v1/alerts/{alert_id}")).json()
    assert [h["to_status"] for h in detail["history"]] == ["open", "acknowledged"]
    assert len({response.json()["acknowledged_by"] for response in responses}) == 1


@pytest.mark.asyncio
async def test_listing_filters_and_paginates(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id, other_vehicle = await geo.vehicle(), await geo.vehicle()
    zone = await geo.circle()
    shipment_id = await geo.shipment(geo.anchor, geo.anchor)
    enter = await raise_alert(db_session_factory, vehicle_id, geofence_id=zone.id)
    exit_ = await raise_alert(
        db_session_factory,
        vehicle_id,
        type=AlertType.GEOFENCE_EXIT,
        severity=AlertSeverity.WARNING,
        geofence_id=zone.id,
    )
    deviation = await raise_alert(
        db_session_factory,
        vehicle_id,
        type=AlertType.ROUTE_DEVIATION,
        severity=AlertSeverity.CRITICAL,
        shipment_id=shipment_id,
    )
    other = await raise_alert(db_session_factory, other_vehicle)
    await async_api.post(f"/api/v1/alerts/{enter}/acknowledge")
    await async_api.post(f"/api/v1/alerts/{exit_}/resolve")

    async def ids(**params: Any) -> list[str]:
        response = await async_api.get("/api/v1/alerts", params=params)
        assert response.status_code == 200, response.text
        return [item["id"] for item in response.json()["items"]]

    everything = await ids(vehicle_id=str(vehicle_id))
    assert everything == [str(deviation), str(exit_), str(enter)]  # newest first
    assert await ids(vehicle_id=str(other_vehicle)) == [str(other)]
    assert await ids(vehicle_id=str(vehicle_id), type="GEOFENCE_EXIT") == [str(exit_)]
    assert await ids(vehicle_id=str(vehicle_id), severity="critical") == [str(deviation)]
    assert await ids(vehicle_id=str(vehicle_id), status="acknowledged") == [str(enter)]
    assert await ids(vehicle_id=str(vehicle_id), status="resolved") == [str(exit_)]
    assert await ids(vehicle_id=str(vehicle_id), unresolved_only="true") == [
        str(deviation),
        str(enter),
    ]
    assert await ids(shipment_id=str(shipment_id)) == [str(deviation)]
    assert await ids(geofence_id=str(zone.id)) == [str(exit_), str(enter)]
    assert await ids(vehicle_id=str(vehicle_id), type="GEOFENCE_ENTER", severity="critical") == []

    page = (
        await async_api.get(
            "/api/v1/alerts", params={"vehicle_id": str(vehicle_id), "page_size": 2, "page": 2}
        )
    ).json()
    assert page["total"] == 3 and page["pages"] == 2 and page["page"] == 2
    assert [item["id"] for item in page["items"]] == [str(enter)]
    assert "history" not in page["items"][0]  # the list is the light representation


@pytest.mark.asyncio
async def test_listing_filters_by_creation_time(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await geo.vehicle()
    await raise_alert(db_session_factory, vehicle_id)
    now = datetime.now(UTC)

    async def count(**params: str) -> int:
        response = await async_api.get(
            "/api/v1/alerts", params={"vehicle_id": str(vehicle_id), **params}
        )
        assert response.status_code == 200, response.text
        return int(response.json()["total"])

    assert await count(created_from=(now - timedelta(minutes=5)).isoformat()) == 1
    assert await count(created_from=(now + timedelta(minutes=5)).isoformat()) == 0
    assert await count(created_to=(now + timedelta(minutes=5)).isoformat()) == 1
    assert await count(created_to=(now - timedelta(minutes=5)).isoformat()) == 0
    assert (
        await count(
            created_from=(now - timedelta(minutes=5)).isoformat(),
            created_to=(now + timedelta(minutes=5)).isoformat(),
        )
        == 1
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params",
    [
        {"page": 0},
        {"page_size": 0},
        {"page_size": 101},
        {"status": "closed"},
        {"type": "UNKNOWN"},
        {"severity": "fatal"},
        {"vehicle_id": "nope"},
        {"created_from": "yesterday"},
        {"created_from": "2026-06-01T12:00:00"},  # no offset
        {"unresolved_only": "maybe"},
    ],
    ids=lambda p: ",".join(f"{k}={v}" for k, v in p.items()),
)
async def test_invalid_list_parameters_are_rejected(
    async_api: httpx.AsyncClient, params: dict[str, Any]
) -> None:
    response = await async_api.get("/api/v1/alerts", params=params)

    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_an_inverted_time_range_is_a_client_error(async_api: httpx.AsyncClient) -> None:
    response = await async_api.get(
        "/api/v1/alerts",
        params={
            "created_from": "2026-06-02T00:00:00+00:00",
            "created_to": "2026-06-01T00:00:00+00:00",
        },
    )

    assert response.status_code == 422, response.text


@pytest.mark.asyncio
async def test_deleting_a_geofence_keeps_its_alerts(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await geo.vehicle()
    zone = await geo.circle()
    alert_id = await raise_alert(db_session_factory, vehicle_id, geofence_id=zone.id)

    assert (await async_api.delete(f"/api/v1/geofences/{zone.id}")).status_code == 204

    body = (await async_api.get(f"/api/v1/alerts/{alert_id}")).json()
    assert body["geofence_id"] is None and body["status"] == "open"
