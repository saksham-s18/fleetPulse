"""Event-time integrity against real PostgreSQL and Redis (no mocks).

Run with the Compose services and a migrated database::

    docker compose up -d postgres redis
    alembic upgrade head
    pytest -m postgres_redis tests/integration/test_event_time_integrity.py

"Legacy" poisoned state is produced the way it really arose: a Redis write
through the live-location script *without* the event-time argument (exactly
what a pre-Milestone-1 worker sends) and PostgreSQL rows whose ``recorded_at``
is beyond ``received_at`` + skew but inside the one-hour database ceiling.
Rows beyond the ceiling can only predate the migration; they are covered by
``test_telemetry_remediation.py`` on a temporary database.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.models.enums import ReplayJobStatus, ZoneState
from app.models.geofence import GeofenceVehicleState
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.live_location import (
    LiveLocationKeys,
    LiveLocationRejectedError,
    LiveLocationRepository,
    PoisonedLocationRepair,
    RepairOutcome,
)
from app.repositories.projection import ProjectionRepository
from app.schemas.live_location import LocationUpdateOutcome
from app.services.geofence_evaluation import GeofenceEvaluator
from app.services.geofence_state import EPOCH, NIL_EVENT_ID
from app.services.route_deviation import (
    DeviationOutcome,
    RouteDeviationConfig,
    RouteDeviationEvaluator,
)
from tests.gps_publisher_fakes import RecordingGpsEventPublisher
from tests.integration.db_helpers import (
    SeedRows,
    create_vehicle_record,
    make_telemetry_row,
    ordered_event_ids,
)
from tests.integration.event_time_support import legacy_write, write
from tests.integration.geo_support import BASE as GEO_BASE
from tests.integration.geo_support import GeoTracker, make_event, offset
from tests.integration.helpers import create_vehicle
from tests.integration.replay_support import JobTracker, latest_event, make_runner

pytestmark = pytest.mark.postgres_redis

SKEW = timedelta(seconds=300)


# ---------------------------------------------------------------------------
# Redis: guard, recovery, compatibility, concurrent-safe repair
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_redis_rejects_a_poisoned_write_at_one_millisecond_past_the_skew(
    redis_client: Redis, namespace: str, live_repository: LiveLocationRepository
) -> None:
    vehicle = uuid4()
    now = datetime.now(UTC)
    projection = ProjectionRepository(redis_client, prefix=namespace)
    assert await projection.register_shadow("shadowns0001")

    with pytest.raises(LiveLocationRejectedError):
        await live_repository.apply(
            write(vehicle, recorded_at=now + SKEW + timedelta(milliseconds=1), received_at=now)
        )
    # Nothing in the active namespace, nothing dual-written to the shadow.
    assert await live_repository.latest(vehicle) is None
    assert (
        await redis_client.exists(LiveLocationKeys(namespace, "shadowns0001").location(vehicle))
        == 0
    )

    boundary = write(vehicle, recorded_at=now + SKEW, received_at=now)
    assert await live_repository.apply(boundary) is LocationUpdateOutcome.APPLIED
    assert await latest_event(live_repository, vehicle) == boundary.event_id


@pytest.mark.asyncio
async def test_a_valid_event_recovers_a_vehicle_whose_redis_state_is_poisoned(
    redis_client: Redis, namespace: str, live_repository: LiveLocationRepository
) -> None:
    vehicle = uuid4()
    now = datetime.now(UTC)
    poisoned = write(vehicle, recorded_at=datetime(2099, 1, 1, tzinfo=UTC), received_at=now)
    # An old worker could store it (this is the incident being fixed) ...
    assert await legacy_write(redis_client, namespace, poisoned) == 1
    # ... and the old comparison would then call every real event stale.
    valid = write(vehicle, recorded_at=now - timedelta(seconds=5), received_at=now)

    assert await live_repository.apply(valid) is LocationUpdateOutcome.APPLIED
    assert await latest_event(live_repository, vehicle) == valid.event_id
    # Normal ordering resumes immediately: an older valid event is stale again.
    older = write(vehicle, recorded_at=now - timedelta(minutes=1), received_at=now)
    assert await live_repository.apply(older) is LocationUpdateOutcome.STALE


@pytest.mark.asyncio
async def test_entry_that_became_invalid_relative_to_its_own_receive_time_is_poisoned(
    redis_client: Redis, namespace: str, live_repository: LiveLocationRepository
) -> None:
    """Even once wall-clock time passes it, a too-early-received entry never wins."""
    vehicle = uuid4()
    now = datetime.now(UTC)
    # Recorded 10 min ago but "received" 40 min ago: 30 min ahead when stored.
    poisoned = write(
        vehicle, recorded_at=now - timedelta(minutes=10), received_at=now - timedelta(minutes=40)
    )
    assert await legacy_write(redis_client, namespace, poisoned) == 1
    valid = write(vehicle, recorded_at=now - timedelta(minutes=20), received_at=now)
    assert await live_repository.apply(valid) is LocationUpdateOutcome.APPLIED


@pytest.mark.asyncio
async def test_repair_never_overwrites_a_concurrent_valid_update(
    redis_client: Redis, namespace: str, live_repository: LiveLocationRepository
) -> None:
    vehicle = uuid4()
    now = datetime.now(UTC)
    repair = PoisonedLocationRepair(redis_client, prefix=namespace, max_future_skew_seconds=300)
    await legacy_write(
        redis_client,
        namespace,
        write(vehicle, recorded_at=now + timedelta(days=9), received_at=now),
    )
    [[found]] = [batch async for batch in repair.scan_poisoned(None)]
    assert found == vehicle

    # Between the scan and the repair, a live valid event recovers the vehicle.
    live = write(vehicle, recorded_at=now, received_at=now)
    assert await live_repository.apply(live) is LocationUpdateOutcome.APPLIED
    stale_replacement = write(vehicle, recorded_at=now - timedelta(hours=1), received_at=now)

    assert await repair.repair(vehicle, None, stale_replacement) is RepairOutcome.SKIPPED
    assert await latest_event(live_repository, vehicle) == live.event_id
    assert await repair.repair(vehicle, None, None) is RepairOutcome.SKIPPED
    assert await latest_event(live_repository, vehicle) == live.event_id


@pytest.mark.asyncio
async def test_repair_replaces_or_removes_a_still_poisoned_entry_atomically(
    redis_client: Redis, namespace: str, live_repository: LiveLocationRepository
) -> None:
    replaced, removed = uuid4(), uuid4()
    now = datetime.now(UTC)
    repair = PoisonedLocationRepair(redis_client, prefix=namespace, max_future_skew_seconds=300)
    for vehicle in (replaced, removed):
        await legacy_write(
            redis_client,
            namespace,
            write(vehicle, recorded_at=now + timedelta(days=1), received_at=now),
        )
    replacement = write(replaced, recorded_at=now - timedelta(minutes=3), received_at=now)

    assert await repair.repair(replaced, None, replacement) is RepairOutcome.REPLACED
    assert await repair.repair(removed, None, None) is RepairOutcome.REMOVED

    assert await latest_event(live_repository, replaced) == replacement.event_id
    assert await live_repository.latest(removed) is None
    keys = LiveLocationKeys(namespace)
    assert await redis_client.zscore(keys.geo, str(removed)) is None
    assert await redis_client.zscore(keys.geo, str(replaced)) is not None
    assert [batch async for batch in repair.scan_poisoned(None)] == []


@pytest.mark.asyncio
async def test_concurrent_valid_writes_and_repairs_never_lose_the_newest_event(
    redis_client: Redis, namespace: str, live_repository: LiveLocationRepository
) -> None:
    """Interleave repairs with live writes many times; the newest valid event wins."""
    now = datetime.now(UTC)
    repair = PoisonedLocationRepair(redis_client, prefix=namespace, max_future_skew_seconds=300)
    vehicles = [uuid4() for _ in range(25)]
    for vehicle in vehicles:
        await legacy_write(
            redis_client,
            namespace,
            write(vehicle, recorded_at=now + timedelta(days=3), received_at=now),
        )
    newest = {vehicle: write(vehicle, recorded_at=now, received_at=now) for vehicle in vehicles}

    async def live(vehicle: UUID) -> None:
        await live_repository.apply(newest[vehicle])

    async def heal(vehicle: UUID) -> None:
        older = write(vehicle, recorded_at=now - timedelta(minutes=30), received_at=now)
        await repair.repair(vehicle, None, older)

    await asyncio.gather(*(task for v in vehicles for task in (heal(v), live(v))))
    # Whatever the interleaving: if the repair ran first, the live write is
    # newer and wins the compare-and-set; if the live write ran first, the
    # repair saw a valid entry and skipped.
    for vehicle in vehicles:
        assert await latest_event(live_repository, vehicle) == newest[vehicle].event_id


# ---------------------------------------------------------------------------
# PostgreSQL: constraint and readers
# ---------------------------------------------------------------------------
async def insert_row(
    factory: async_sessionmaker[AsyncSession],
    vehicle: UUID,
    *,
    recorded_at: datetime,
    received_at: datetime,
    event_id: UUID | None = None,
) -> UUID:
    event_id = event_id or uuid4()
    async with factory() as session:
        await session.execute(
            text(
                "INSERT INTO gps_telemetry (event_id, vehicle_id, latitude, longitude, "
                "speed_kmh, recorded_at, received_at) "
                "VALUES (:id, :vehicle, 48.1, 11.5, 30, :recorded, :received)"
            ),
            {"id": event_id, "vehicle": vehicle, "recorded": recorded_at, "received": received_at},
        )
        await session.commit()
    return event_id


async def delete_rows(factory: async_sessionmaker[AsyncSession], ids: list[UUID]) -> None:
    async with factory() as session:
        await session.execute(
            text("DELETE FROM gps_telemetry WHERE event_id = ANY(:ids)"), {"ids": ids}
        )
        await session.commit()


@pytest.mark.asyncio
async def test_database_constraint_rejects_rows_beyond_one_hour(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle = await create_vehicle_record(db_session_factory)
    received = datetime.now(UTC)
    inside = await insert_row(
        db_session_factory, vehicle, recorded_at=received + timedelta(hours=1), received_at=received
    )
    try:
        with pytest.raises(IntegrityError, match="ck_gps_telemetry_recorded_at_not_future"):
            await insert_row(
                db_session_factory,
                vehicle,
                recorded_at=received + timedelta(hours=1, milliseconds=1),
                received_at=received,
            )
    finally:
        await delete_rows(db_session_factory, [inside])


@pytest.mark.asyncio
async def test_readers_ignore_future_dated_rows(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    vehicle = await create_vehicle_record(db_session_factory)
    received = datetime(2001, 5, 1, 12, 0, tzinfo=UTC)
    valid = await insert_row(
        db_session_factory,
        vehicle,
        recorded_at=received - timedelta(minutes=1),
        received_at=received,
    )
    boundary = await insert_row(
        db_session_factory, vehicle, recorded_at=received + SKEW, received_at=received
    )
    poisoned = await insert_row(
        db_session_factory,
        vehicle,
        recorded_at=received + timedelta(minutes=50),
        received_at=received,
    )
    try:
        async with db_session_factory() as session:
            repository = GpsTelemetryRepository(session, max_future_skew_seconds=300)
            # Route deviation's "has a newer observation" check.
            assert await repository.has_newer(vehicle, after=received + SKEW) is False
            assert await repository.has_newer(vehicle, after=received) is True
            newest = await repository.newest_valid(vehicle)
            assert newest is not None and newest.event_id == boundary
            batch = await repository.list_replay_batch(
                vehicle_id=vehicle,
                shipment_id=None,
                start=None,
                end=None,
                after_recorded_at=None,
                after_event_id=None,
                limit=10,
            )
            assert [row.event_id for row in batch] == [valid, boundary]
            assert await repository.has_telemetry(vehicle) is True
    finally:
        await delete_rows(db_session_factory, [valid, boundary, poisoned])


# ---------------------------------------------------------------------------
# Projection rebuild with legacy poisoned state
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_rebuild_ignores_legacy_poisoned_rows_and_replaces_poisoned_redis_state(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
) -> None:
    vehicle = await create_vehicle_record(db_session_factory)
    received = datetime(2001, 3, 9, 12, 0, tzinfo=UTC)
    good, newest = ordered_event_ids(2)
    await seed_rows(
        [
            make_telemetry_row(vehicle, event_id=good, recorded_at=received - timedelta(minutes=2)),
            make_telemetry_row(vehicle, event_id=newest, recorded_at=received),
        ]
    )
    poisoned = await insert_row(
        db_session_factory,
        vehicle,
        recorded_at=received + timedelta(minutes=45),
        received_at=received,
    )
    try:
        # The live projection holds a poisoned entry an old worker wrote.
        await legacy_write(
            redis_client,
            replay_settings.redis_key_prefix,
            write(vehicle, recorded_at=datetime(2099, 1, 1, tzinfo=UTC), received_at=received),
        )

        job = await jobs.create(kind="rebuild", batch_size=50)
        await make_runner(replay_settings, db_session_factory, redis_client).run_next()

        done = await jobs.get(job.id)
        # Before Milestone 1 this failed verification ("regressed") forever.
        assert done.status is ReplayJobStatus.COMPLETED, done.error_message
        assert await latest_event(live_repository, vehicle) == newest
    finally:
        await delete_rows(db_session_factory, [poisoned])


# ---------------------------------------------------------------------------
# Geofence and route deviation recover from legacy state
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_geofence_state_poisoned_by_a_future_event_recovers_without_duplicates(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await geo.vehicle()
    zone = await geo.circle(dwell_seconds=0)
    async with db_session_factory() as session:
        session.add(
            GeofenceVehicleState(
                geofence_id=zone.id,
                vehicle_id=vehicle,
                zone_state=ZoneState.OUTSIDE,
                last_event_id=uuid4(),
                last_recorded_at=datetime(2099, 1, 1, tzinfo=UTC),
            )
        )
        await session.commit()
    evaluator = GeofenceEvaluator(db_session_factory, cache_ttl_seconds=0)
    inside = make_event(vehicle, geo.anchor, seconds=0)

    first = await evaluator.evaluate(inside)
    again = await evaluator.evaluate(inside)

    # Other active geofences in the shared database are evaluated too, so
    # only this zone's effects are asserted exactly.
    assert first.alerts_created == 1 and first.out_of_order == 0
    assert again.alerts_created == 0 and again.evaluated == 0
    assert len(await geo.alerts(vehicle, geofence_id=zone.id)) == 1
    state = await geo.state(zone.id, vehicle)
    assert state is not None and state.zone_state is ZoneState.INSIDE
    assert state.last_event_id == inside.event_id
    assert (state.last_recorded_at, state.last_event_id) != (EPOCH, NIL_EVENT_ID)


@pytest.mark.asyncio
async def test_route_deviation_is_not_suppressed_by_a_future_dated_row(
    geo: GeoTracker, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    vehicle = await geo.vehicle()
    origin, destination = offset(geo.anchor, 0, -20_000), offset(geo.anchor, 0, 20_000)
    shipment = await geo.shipment(origin, destination)
    # A legacy row recorded at GEO_BASE + 50 min but received at GEO_BASE:
    # inside the 1 h database ceiling, beyond the skew, "newer" than the event.
    received_ago = (datetime.now(UTC) - GEO_BASE).total_seconds()
    await geo.telemetry(vehicle, offset(geo.anchor, 100), seconds=3000, received_ago=received_ago)
    evaluator = RouteDeviationEvaluator(
        db_session_factory,
        RouteDeviationConfig(
            enabled=True, threshold_meters=1000.0, min_consecutive_events=1, clear_ratio=0.8
        ),
        cache_ttl_seconds=0,
    )
    event = make_event(vehicle, offset(geo.anchor, 1500), seconds=0, shipment_id=shipment)

    result = await evaluator.evaluate(event)

    assert result.outcome is DeviationOutcome.ALERT  # was STALE before Milestone 1


# ---------------------------------------------------------------------------
# HTTP ingest
# ---------------------------------------------------------------------------
def test_http_ingest_rejects_future_events_with_422_and_publishes_nothing(
    client: TestClient, gps_publisher: RecordingGpsEventPublisher
) -> None:
    vehicle = create_vehicle(client)
    future = datetime.now(UTC) + timedelta(seconds=301)

    response = client.post(
        "/api/v1/locations",
        json={
            "event_id": str(uuid4()),
            "vehicle_id": vehicle["id"],
            "latitude": 52.52,
            "longitude": 13.405,
            "speed_kmph": 31.5,
            "recorded_at": future.isoformat(),
        },
    )

    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert error["code"] == "validation_error"
    assert error["details"][0]["location"] == ["body", "recorded_at"]
    assert error["details"][0]["type"] == "invalid_event_time"
    assert gps_publisher.events == []

    too_fast = client.post(
        "/api/v1/locations",
        json={
            "event_id": str(uuid4()),
            "vehicle_id": vehicle["id"],
            "latitude": 52.52,
            "longitude": 13.405,
            "speed_kmph": 400.5,
            "recorded_at": datetime.now(UTC).isoformat(),
        },
    )
    assert too_fast.status_code == 422
    assert too_fast.json()["error"]["details"][0]["type"] == "invalid_speed"
    assert gps_publisher.events == []
