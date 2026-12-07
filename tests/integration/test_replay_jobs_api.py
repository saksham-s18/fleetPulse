"""Replay job REST API against real PostgreSQL, Redis and the real job runner.

Run with the Compose services and a migrated database::

    docker compose up -d postgres redis
    alembic upgrade head
    pytest -m postgres_redis tests/integration/test_replay_jobs_api.py

Jobs created through the API are tracked by the ``jobs`` fixture, which deletes
them afterwards (runners claim *any* queued job, so none may leak).
"""

from collections.abc import AsyncIterator
from typing import Any
from uuid import UUID, uuid4

import httpx2 as httpx
import pytest
import pytest_asyncio
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.infrastructure.database import get_db_session
from app.main import create_app
from app.repositories.live_location import LiveLocationRepository, LiveLocationStoreError
from app.schemas.live_location import LiveLocationWrite
from tests.integration.db_helpers import SeedRows, create_shipment_record, create_vehicle_record
from tests.integration.replay_support import (
    BASE,
    ApplyProbe,
    JobTracker,
    latest_event,
    make_runner,
    seed_series,
)

pytestmark = pytest.mark.postgres_redis


@pytest_asyncio.fixture
async def api(
    db_session_factory: async_sessionmaker[AsyncSession], jobs: JobTracker
) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app()

    async def session_override() -> AsyncIterator[AsyncSession]:
        async with db_session_factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = session_override
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        yield client


async def queue(api: httpx.AsyncClient, jobs: JobTracker, **payload: Any) -> dict[str, Any]:
    """POST a job and register it for cleanup."""
    response = await api.post("/api/v1/replay-jobs", json=payload)
    assert response.status_code == 202, response.text
    body: dict[str, Any] = response.json()
    jobs.created.append(UUID(body["id"]))
    return body


@pytest.mark.asyncio
async def test_create_returns_a_queued_job_with_zeroed_progress(
    api: httpx.AsyncClient, jobs: JobTracker
) -> None:
    body = await queue(api, jobs)

    assert body["status"] == "queued"
    assert body["kind"] == "incremental"
    assert body["batch_size"] == 100
    assert body["attempts"] == 0 and body["cancel_requested"] is False
    assert body["progress"] == {
        "batches_done": 0,
        "events_scanned": 0,
        "events_applied": 0,
        "events_unchanged": 0,
        "events_stale": 0,
        "events_rejected": 0,
        "cursor": None,
        "last_checkpoint_at": None,
    }
    assert body["locked_by"] is None and body["error_code"] is None

    fetched = await api.get(f"/api/v1/replay-jobs/{body['id']}")
    assert fetched.status_code == 200
    assert fetched.json()["id"] == body["id"]


@pytest.mark.asyncio
async def test_scope_window_and_limits_are_persisted(
    api: httpx.AsyncClient,
    jobs: JobTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle_id = await create_vehicle_record(db_session_factory)

    body = await queue(
        api,
        jobs,
        vehicle_id=str(vehicle_id),
        window_start="2026-01-01T00:00:00+02:00",
        window_end="2026-01-02T00:00:00Z",
        batch_size=250,
        max_events=1000,
    )

    assert body["vehicle_id"] == str(vehicle_id)
    assert body["window_start"].startswith("2025-12-31T22:00:00")  # normalised to UTC
    assert body["batch_size"] == 250 and body["max_events"] == 1000


@pytest.mark.asyncio
async def test_rebuild_can_be_queued_once_until_it_is_cancelled(
    api: httpx.AsyncClient, jobs: JobTracker
) -> None:
    first = await queue(api, jobs, kind="rebuild")
    assert first["kind"] == "rebuild"

    duplicate = await api.post("/api/v1/replay-jobs", json={"kind": "rebuild"})
    assert duplicate.status_code == 409
    assert duplicate.json()["error"]["code"] == "conflict"

    cancelled = await api.post(f"/api/v1/replay-jobs/{first['id']}/cancel")
    assert cancelled.status_code == 200

    await queue(api, jobs, kind="rebuild")  # the slot is free again


@pytest.mark.asyncio
async def test_identical_active_scope_conflicts_but_other_scopes_coexist(
    api: httpx.AsyncClient,
    jobs: JobTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    first_vehicle = await create_vehicle_record(db_session_factory)
    second_vehicle = await create_vehicle_record(db_session_factory)
    await queue(api, jobs, vehicle_id=str(first_vehicle))

    duplicate = await api.post("/api/v1/replay-jobs", json={"vehicle_id": str(first_vehicle)})
    assert duplicate.status_code == 409

    await queue(api, jobs, vehicle_id=str(second_vehicle))
    await queue(api, jobs)  # fleet-wide
    # Same vehicle, different batch size is still the same scope.
    assert (
        await api.post(
            "/api/v1/replay-jobs", json={"vehicle_id": str(first_vehicle), "batch_size": 7}
        )
    ).status_code == 409


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "payload",
    [
        {"kind": "rebuild", "vehicle_id": str(uuid4())},
        {"kind": "rebuild", "max_events": 5},
        {"kind": "rebuild", "window_start": "2026-01-01T00:00:00Z"},
        {"vehicle_id": str(uuid4()), "shipment_id": str(uuid4())},
        {"window_start": "2026-01-01T00:00:00"},  # no timezone offset
        {"window_start": "2026-01-02T00:00:00Z", "window_end": "2026-01-01T00:00:00Z"},
        {"batch_size": 0},
        {"batch_size": 5001},
        {"max_events": 0},
        {"kind": "sideways"},
        {"vehicle_id": "not-a-uuid"},
        {"unknown_field": 1},
    ],
    ids=lambda payload: ",".join(payload),
)
async def test_invalid_requests_are_rejected_with_422(
    api: httpx.AsyncClient, payload: dict[str, Any]
) -> None:
    response = await api.post("/api/v1/replay-jobs", json=payload)

    assert response.status_code == 422, response.text
    assert response.json()["error"]["code"] == "validation_error"


@pytest.mark.asyncio
async def test_unknown_vehicle_shipment_and_job_are_404(api: httpx.AsyncClient) -> None:
    for payload in ({"vehicle_id": str(uuid4())}, {"shipment_id": str(uuid4())}):
        response = await api.post("/api/v1/replay-jobs", json=payload)
        assert response.status_code == 404, response.text
        assert response.json()["error"]["code"] == "not_found"

    assert (await api.get(f"/api/v1/replay-jobs/{uuid4()}")).status_code == 404
    assert (await api.post(f"/api/v1/replay-jobs/{uuid4()}/cancel")).status_code == 404
    assert (await api.get("/api/v1/replay-jobs/not-a-uuid")).status_code == 422


@pytest.mark.asyncio
async def test_shipment_scoped_job_is_accepted(
    api: httpx.AsyncClient,
    jobs: JobTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    shipment_id = await create_shipment_record(db_session_factory)

    body = await queue(api, jobs, shipment_id=str(shipment_id))

    assert body["shipment_id"] == str(shipment_id)


@pytest.mark.asyncio
async def test_cancelling_a_queued_job_is_immediate_and_not_repeatable(
    api: httpx.AsyncClient, jobs: JobTracker
) -> None:
    job = await queue(api, jobs)

    cancelled = await api.post(f"/api/v1/replay-jobs/{job['id']}/cancel")

    assert cancelled.status_code == 200
    assert cancelled.json()["status"] == "cancelled"
    assert cancelled.json()["finished_at"] is not None
    again = await api.post(f"/api/v1/replay-jobs/{job['id']}/cancel")
    assert again.status_code == 409
    assert "cancelled" in again.json()["error"]["message"]


@pytest.mark.asyncio
async def test_listing_paginates_filters_and_orders_newest_first(
    api: httpx.AsyncClient,
    jobs: JobTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicles = [await create_vehicle_record(db_session_factory) for _ in range(3)]
    created = [await queue(api, jobs, vehicle_id=str(vehicle)) for vehicle in vehicles]
    cancelled = await api.post(f"/api/v1/replay-jobs/{created[0]['id']}/cancel")
    assert cancelled.status_code == 200

    queued = await api.get("/api/v1/replay-jobs", params={"status": "queued", "page_size": 2})
    body = queued.json()
    assert queued.status_code == 200
    assert body["total"] == 2 and len(body["items"]) == 2  # the fixture guarantees no others
    assert [item["id"] for item in body["items"]] == [created[2]["id"], created[1]["id"]]

    first_page = (await api.get("/api/v1/replay-jobs", params={"page_size": 2})).json()
    second_page = (await api.get("/api/v1/replay-jobs", params={"page_size": 2, "page": 2})).json()
    assert first_page["total"] >= 3 and first_page["pages"] >= 2
    assert not {i["id"] for i in first_page["items"]} & {i["id"] for i in second_page["items"]}

    only_cancelled = (await api.get("/api/v1/replay-jobs", params={"status": "cancelled"})).json()
    assert created[0]["id"] in {item["id"] for item in only_cancelled["items"]}
    rebuilds = (await api.get("/api/v1/replay-jobs", params={"kind": "rebuild"})).json()
    assert all(item["kind"] == "rebuild" for item in rebuilds["items"])

    for params in ({"page": 0}, {"page_size": 101}, {"status": "nope"}, {"kind": "nope"}):
        assert (await api.get("/api/v1/replay-jobs", params=params)).status_code == 422


@pytest.mark.asyncio
async def test_a_queued_job_runs_to_completion_and_progress_is_visible_through_the_api(
    api: httpx.AsyncClient,
    jobs: JobTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 5)
    job = await queue(api, jobs, vehicle_id=str(vehicle), batch_size=2)

    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    done = (await api.get(f"/api/v1/replay-jobs/{job['id']}")).json()
    assert done["status"] == "completed"
    assert done["progress"]["events_scanned"] == 5
    assert done["progress"]["events_applied"] == 5
    assert done["progress"]["batches_done"] == 3  # 2 + 2 + 1
    assert done["progress"]["cursor"]["event_id"] == str(events[-1])
    assert done["progress"]["last_checkpoint_at"] is not None
    assert done["finished_at"] is not None and done["error_code"] is None
    assert await latest_event(live_repository, vehicle) == events[-1]
    # A finished job cannot be cancelled afterwards.
    assert (await api.post(f"/api/v1/replay-jobs/{job['id']}/cancel")).status_code == 409


@pytest.mark.asyncio
async def test_cancelling_a_running_job_through_the_api_stops_it_at_a_checkpoint(
    api: httpx.AsyncClient,
    jobs: JobTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    apply_probe: ApplyProbe,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 8, start=BASE)
    job = await queue(api, jobs, vehicle_id=str(vehicle), batch_size=2)
    cancel_responses: list[httpx.Response] = []

    async def cancel_during_second_batch(
        _repository: LiveLocationRepository, write: LiveLocationWrite
    ) -> None:
        if write.event_id == events[2]:
            cancel_responses.append(await api.post(f"/api/v1/replay-jobs/{job['id']}/cancel"))

    apply_probe.hook = cancel_during_second_batch
    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    assert cancel_responses[0].status_code == 200
    assert cancel_responses[0].json()["cancel_requested"] is True
    assert cancel_responses[0].json()["status"] == "running"  # the worker stops it, not the API
    final = (await api.get(f"/api/v1/replay-jobs/{job['id']}")).json()
    assert final["status"] == "cancelled"
    assert final["progress"]["events_scanned"] < 8  # stopped before the end
    assert final["finished_at"] is not None


@pytest.mark.asyncio
async def test_a_failed_job_reports_a_safe_error_through_the_api(
    api: httpx.AsyncClient,
    jobs: JobTracker,
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    apply_probe: ApplyProbe,
) -> None:
    vehicle, _ = await seed_series(db_session_factory, seed_rows, 3)
    job = await queue(api, jobs, vehicle_id=str(vehicle))

    async def outage(_repository: LiveLocationRepository, _write: LiveLocationWrite) -> None:
        raise LiveLocationStoreError("redis://user:hunter2@cache:6379 unreachable")

    apply_probe.hook = outage
    await make_runner(replay_settings, db_session_factory, redis_client, max_attempts=1).run_next()

    failed = (await api.get(f"/api/v1/replay-jobs/{job['id']}")).json()
    assert failed["status"] == "failed"
    assert failed["error_code"] == "redis_unavailable"
    assert "hunter2" not in str(failed) and "redis://" not in str(failed)
