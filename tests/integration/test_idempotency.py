"""Idempotency-Key on create routes without a natural unique key (real PostgreSQL).

Covers: replay of the same request, rejection of a reused key, concurrent
submissions creating exactly one resource, retry after a failed attempt,
expiry, a deleted resource, and token-issuing operations whose secret is never
stored or replayed.
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest
import pytest_asyncio
from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.idempotency import idempotency_scope
from app.models import AuditEvent, DeviceCredential, Geofence, IdempotencyKey
from app.security.context import actor_scope
from app.services.audit import AuditAction
from tests.integration.geo_support import GeoTracker

pytestmark = pytest.mark.integration

GEOFENCES = "/api/v1/geofences"


@pytest_asyncio.fixture
async def keys(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> AsyncIterator[list[str]]:
    """Fresh keys for one test; their rows are removed afterwards."""
    used: list[str] = []
    yield used
    async with db_session_factory() as session:
        await session.execute(delete(IdempotencyKey).where(IdempotencyKey.key.in_(used)))
        await session.commit()


def new_key(keys: list[str]) -> str:
    key = f"idem-test-{uuid4()}"
    keys.append(key)
    return key


def circle(geo: GeoTracker, **overrides: Any) -> dict[str, Any]:
    return {
        "name": f"idem-{uuid4().hex[:8]}",
        "shape": "circle",
        "center_latitude": geo.anchor[0],
        "center_longitude": geo.anchor[1],
        "radius_meters": 300,
        **overrides,
    }


async def geofences_named(factory: async_sessionmaker[AsyncSession], name: str) -> list[Geofence]:
    async with factory() as session:
        return list((await session.scalars(select(Geofence).where(Geofence.name == name))).all())


def track(geo: GeoTracker, body: dict[str, Any]) -> None:
    geofence_id = UUID(body["id"])
    if geofence_id not in geo.geofence_ids:
        geo.geofence_ids.append(geofence_id)


@pytest.mark.asyncio
async def test_a_resent_create_returns_the_first_geofence(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    keys: list[str],
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payload, key = circle(geo), new_key(keys)
    first = await async_api.post(GEOFENCES, json=payload, headers={"Idempotency-Key": key})
    track(geo, first.json())
    again = await async_api.post(GEOFENCES, json=payload, headers={"Idempotency-Key": key})

    assert first.status_code == again.status_code == 201
    assert "Idempotent-Replayed" not in first.headers
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json() == first.json()
    assert len(await geofences_named(db_session_factory, payload["name"])) == 1
    async with db_session_factory() as session:
        audits = await session.scalar(
            select(func.count())
            .select_from(AuditEvent)
            .where(
                AuditEvent.action == AuditAction.GEOFENCE_CREATE,
                AuditEvent.resource_id == first.json()["id"],
            )
        )
    assert audits == 1  # the replay changed nothing, so it audited nothing


@pytest.mark.asyncio
async def test_reusing_a_key_for_a_different_request_is_rejected(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    keys: list[str],
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    key = new_key(keys)
    first = await async_api.post(GEOFENCES, json=circle(geo), headers={"Idempotency-Key": key})
    track(geo, first.json())
    other = circle(geo)
    reused = await async_api.post(GEOFENCES, json=other, headers={"Idempotency-Key": key})

    assert reused.status_code == 422
    assert reused.json()["error"]["code"] == "idempotency_key_reused"
    assert await geofences_named(db_session_factory, other["name"]) == []


@pytest.mark.asyncio
async def test_concurrent_submissions_with_one_key_create_one_geofence(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    keys: list[str],
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payload, key = circle(geo), new_key(keys)
    responses = await asyncio.gather(
        *(
            async_api.post(GEOFENCES, json=payload, headers={"Idempotency-Key": key})
            for _ in range(6)
        )
    )
    for response in responses:
        assert response.status_code == 201, response.text
    track(geo, responses[0].json())
    assert len({response.json()["id"] for response in responses}) == 1
    assert sum("Idempotent-Replayed" not in r.headers for r in responses) == 1
    assert len(await geofences_named(db_session_factory, payload["name"])) == 1


@pytest.mark.asyncio
async def test_a_failed_attempt_records_nothing_and_the_retry_executes(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    keys: list[str],
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    key = new_key(keys)
    missing_vehicle = uuid4()
    payload = circle(geo, vehicle_id=str(missing_vehicle))
    failed = await async_api.post(GEOFENCES, json=payload, headers={"Idempotency-Key": key})
    assert failed.status_code == 404
    async with db_session_factory() as session:
        recorded = await session.scalar(
            select(func.count()).select_from(IdempotencyKey).where(IdempotencyKey.key == key)
        )
    assert recorded == 0  # rolled back with the failed operation

    vehicle_id = await geo.vehicle()
    retried = await async_api.post(
        GEOFENCES, json={**payload, "vehicle_id": str(vehicle_id)}, headers={"Idempotency-Key": key}
    )
    assert retried.status_code == 201
    track(geo, retried.json())


@pytest.mark.asyncio
async def test_an_expired_key_is_free_again(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    keys: list[str],
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    key = new_key(keys)
    first = await async_api.post(GEOFENCES, json=circle(geo), headers={"Idempotency-Key": key})
    track(geo, first.json())
    async with db_session_factory() as session:
        past = datetime.now(UTC) - timedelta(hours=1)
        await session.execute(
            update(IdempotencyKey)
            .where(IdempotencyKey.key == key)
            .values(created_at=past - timedelta(days=1), expires_at=past)
        )
        await session.commit()

    second = await async_api.post(GEOFENCES, json=circle(geo), headers={"Idempotency-Key": key})
    assert second.status_code == 201
    track(geo, second.json())
    assert second.json()["id"] != first.json()["id"]
    assert "Idempotent-Replayed" not in second.headers


@pytest.mark.asyncio
async def test_expired_keys_are_cleaned_up_by_new_keys(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    keys: list[str],
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    stale = [new_key(keys) for _ in range(3)]
    past = datetime.now(UTC) - timedelta(hours=1)
    async with db_session_factory() as session:
        for key in stale:
            session.add(
                IdempotencyKey(
                    scope="cleanup-test",
                    key=key,
                    request_hash="0" * 64,
                    resource_type="geofence",
                    resource_id=uuid4(),
                    status_code=201,
                    created_at=past - timedelta(days=1),
                    expires_at=past,
                )
            )
        await session.commit()
    fresh = await async_api.post(
        GEOFENCES, json=circle(geo), headers={"Idempotency-Key": new_key(keys)}
    )
    track(geo, fresh.json())
    async with db_session_factory() as session:
        left = await session.scalar(
            select(func.count()).select_from(IdempotencyKey).where(IdempotencyKey.key.in_(stale))
        )
    assert left == 0


@pytest.mark.asyncio
async def test_a_replay_of_a_deleted_geofence_is_a_conflict(
    async_api: httpx.AsyncClient, geo: GeoTracker, keys: list[str]
) -> None:
    payload, key = circle(geo), new_key(keys)
    first = await async_api.post(GEOFENCES, json=payload, headers={"Idempotency-Key": key})
    assert (await async_api.delete(f"{GEOFENCES}/{first.json()['id']}")).status_code == 204
    replay = await async_api.post(GEOFENCES, json=payload, headers={"Idempotency-Key": key})
    assert replay.status_code == 409
    assert replay.json()["error"]["code"] == "idempotency_resource_gone"
    assert replay.json()["error"]["details"] == {"geofence_id": first.json()["id"]}


@pytest.mark.parametrize("key", ["has space", "tab\there", "é-unicode"])
@pytest.mark.asyncio
async def test_malformed_keys_are_rejected(
    async_api: httpx.AsyncClient, geo: GeoTracker, key: str
) -> None:
    response = await async_api.post(
        GEOFENCES,
        json=circle(geo),
        headers={b"Idempotency-Key": key.encode("utf-8")},
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "bad_request"


@pytest.mark.asyncio
async def test_requests_without_a_key_are_unchanged(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payload = circle(geo)
    for _ in range(2):
        response = await async_api.post(GEOFENCES, json=payload)
        assert response.status_code == 201
        track(geo, response.json())
    assert len(await geofences_named(db_session_factory, payload["name"])) == 2


def test_keys_are_scoped_to_the_caller() -> None:
    with actor_scope(user_id=None, label="user:aaaa"):
        alice = idempotency_scope("geofence.create")
    with actor_scope(user_id=None, label="user:bbbb"):
        bob = idempotency_scope("geofence.create")
    assert alice != bob
    assert idempotency_scope("geofence.create") == "anonymous:geofence.create"


# -- device credentials: the token is never stored, so it is never replayed ------------------


@pytest.mark.asyncio
async def test_a_resent_issue_never_creates_a_second_credential(
    async_api: httpx.AsyncClient,
    geo: GeoTracker,
    keys: list[str],
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await geo.vehicle()
    path, key = f"/api/v1/vehicles/{vehicle_id}/device-credentials", new_key(keys)
    responses = await asyncio.gather(
        *(
            async_api.post(path, json={"label": "tracker"}, headers={"Idempotency-Key": key})
            for _ in range(4)
        )
    )
    issued = [r for r in responses if r.status_code == 201]
    refused = [r for r in responses if r.status_code == 409]
    assert len(issued) == 1 and len(refused) == 3
    credential_id = issued[0].json()["id"]
    for response in refused:
        body = response.json()["error"]
        assert body["code"] == "idempotency_replay_unavailable"
        assert body["details"] == {"credential_id": credential_id}
        assert "fpd_" not in response.text  # the token is never replayed
    try:
        async with db_session_factory() as session:
            credentials = list(
                (
                    await session.scalars(
                        select(DeviceCredential).where(DeviceCredential.vehicle_id == vehicle_id)
                    )
                ).all()
            )
            assert [str(c.id) for c in credentials] == [credential_id]
            stored = await session.get(
                IdempotencyKey, (idempotency_scope("device_credential.issue"), key)
            )
            assert stored is not None and stored.resource_id == UUID(credential_id)
            assert "fpd_" not in f"{stored.request_hash}{stored.resource_type}"
    finally:
        async with db_session_factory() as session:
            await session.execute(
                delete(DeviceCredential).where(DeviceCredential.vehicle_id == vehicle_id)
            )
            await session.execute(delete(AuditEvent).where(AuditEvent.resource_id == credential_id))
            await session.commit()
