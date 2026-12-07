"""Full Redis projection rebuild against real PostgreSQL and Redis.

Run with the Compose services and a migrated database::

    docker compose up -d postgres redis
    alembic upgrade head
    pytest -m postgres_redis tests/integration/test_projection_rebuild.py

The active projection must stay intact while a rebuild runs and when it fails;
live writes during a rebuild must survive activation; a crashed rebuild must be
resumable. Every test uses its own Redis key prefix, so the "active
projection" under test is isolated from other tests.
"""

from __future__ import annotations

from collections.abc import Awaitable
from datetime import timedelta
from typing import cast
from uuid import UUID, uuid4

import pytest
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.exceptions import ConflictError
from app.models.enums import ReplayJobStatus
from app.repositories.live_location import (
    LiveLocationKeys,
    LiveLocationRepository,
    LiveLocationStoreError,
)
from app.repositories.projection import ProjectionRepository
from app.schemas.live_location import LiveLocationWrite, LocationUpdateOutcome
from tests.integration.db_helpers import (
    SeedRows,
    create_vehicle_record,
    make_telemetry_row,
    ordered_event_ids,
)
from tests.integration.replay_support import (
    BASE,
    ApplyProbe,
    JobTracker,
    SimulatedCrash,
    latest_event,
    make_runner,
    seed_series,
)

pytestmark = pytest.mark.postgres_redis


async def stored_field(client: Redis, key: str, field: str) -> str | None:
    return await cast(Awaitable[str | None], client.hget(key, field))


async def stored_hash(client: Redis, key: str) -> dict[str, str]:
    return await cast(Awaitable[dict[str, str]], client.hgetall(key))


def live_write(
    vehicle_id: UUID, event_id: UUID, *, seconds: int, latitude: float = 48.0
) -> LiveLocationWrite:
    moment = BASE + timedelta(seconds=seconds)
    return LiveLocationWrite(
        vehicle_id=vehicle_id,
        event_id=event_id,
        latitude=latitude,
        longitude=11.0,
        speed_kmh=10.0,
        heading=None,
        recorded_at=moment,
        received_at=moment,
    )


async def prior_projection(
    repository: LiveLocationRepository, vehicle_id: UUID, event_id: UUID, *, seconds: int
) -> None:
    """Put one (stale) observation into the legacy active projection."""
    outcome = await repository.apply(live_write(vehicle_id, event_id, seconds=seconds))
    assert outcome is LocationUpdateOutcome.APPLIED


@pytest.mark.asyncio
async def test_rebuild_replaces_the_projection_and_switches_namespace_atomically(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
) -> None:
    first_vehicle, first_events = await seed_series(db_session_factory, seed_rows, 5)
    second_vehicle, second_events = await seed_series(db_session_factory, seed_rows, 3)
    # The old projection is behind PostgreSQL for the first vehicle and has
    # never seen the second one: exactly what a rebuild must repair.
    await prior_projection(live_repository, first_vehicle, uuid4(), seconds=-100)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    assert await projection.active_namespace() is None

    job = await jobs.create(kind="rebuild", batch_size=2)
    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED, done.error_message
    assert done.target_namespace is not None and done.phase == "cleanup"
    assert await projection.active_namespace() == done.target_namespace
    assert await projection.shadow_namespace() is None
    # Readers resolve the new namespace and see the rebuilt state.
    assert await latest_event(live_repository, first_vehicle) == first_events[-1]
    assert await latest_event(live_repository, second_vehicle) == second_events[-1]
    # The superseded (legacy) namespace is gone.
    legacy = LiveLocationKeys(replay_settings.redis_key_prefix)
    assert await redis_client.exists(legacy.geo) == 0
    assert await redis_client.exists(legacy.location(first_vehicle)) == 0
    # Writers resolve it too: a new live event lands in the new namespace only.
    newer = ordered_event_ids(1)[0]
    await live_repository.apply(live_write(first_vehicle, newer, seconds=1000))
    active_keys = LiveLocationKeys(replay_settings.redis_key_prefix, done.target_namespace)
    assert await stored_field(redis_client, active_keys.location(first_vehicle), "event_id") == str(
        newer
    )
    assert await redis_client.exists(legacy.location(first_vehicle)) == 0


@pytest.mark.asyncio
async def test_live_events_during_a_rebuild_survive_activation(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 6)
    live_event, new_vehicle_event = ordered_event_ids(2)
    new_vehicle = await create_vehicle_record(db_session_factory)
    injected = {"done": False}

    async def live_traffic_mid_replay(
        repository: LiveLocationRepository, write: LiveLocationWrite
    ) -> None:
        # Fires when the rebuild (pinned to the shadow) reaches the 4th row.
        if (
            repository.namespace is not None
            and write.event_id == events[3]
            and not injected["done"]
        ):
            injected["done"] = True
            # PostgreSQL first (as the real consumer does), then the Redis
            # projection through the normal, namespace-following repository.
            await seed_rows(
                [
                    make_telemetry_row(
                        vehicle, event_id=live_event, recorded_at=BASE + timedelta(seconds=500)
                    ),
                    make_telemetry_row(
                        new_vehicle,
                        event_id=new_vehicle_event,
                        recorded_at=BASE + timedelta(seconds=501),
                    ),
                ]
            )
            for vid, eid, secs in (
                (vehicle, live_event, 500),
                (new_vehicle, new_vehicle_event, 501),
            ):
                assert (
                    await live_repository.apply(live_write(vid, eid, seconds=secs))
                    is LocationUpdateOutcome.APPLIED
                )

    apply_probe.hook = live_traffic_mid_replay
    job = await jobs.create(kind="rebuild", batch_size=2)
    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED, done.error_message
    assert injected["done"]
    # The live event is newer than every replayed row and must have survived;
    # the brand-new vehicle must be present in the new active projection.
    assert await latest_event(live_repository, vehicle) == live_event
    assert await latest_event(live_repository, new_vehicle) == new_vehicle_event
    shadow_registered = await ProjectionRepository(
        redis_client, prefix=replay_settings.redis_key_prefix
    ).shadow_namespace()
    assert shadow_registered is None


@pytest.mark.asyncio
async def test_failed_rebuild_leaves_the_active_projection_untouched(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 6)
    await prior_projection(live_repository, vehicle, events[0], seconds=0)
    legacy = LiveLocationKeys(replay_settings.redis_key_prefix)
    before = await stored_hash(redis_client, legacy.location(vehicle))
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)

    async def shadow_outage(repository: LiveLocationRepository, write: LiveLocationWrite) -> None:
        if repository.namespace is not None and write.event_id == events[3]:
            raise LiveLocationStoreError("simulated outage while filling the shadow")

    apply_probe.hook = shadow_outage
    job = await jobs.create(kind="rebuild", batch_size=2)
    await make_runner(replay_settings, db_session_factory, redis_client, max_attempts=1).run_next()

    failed = await jobs.get(job.id)
    assert failed.status is ReplayJobStatus.FAILED
    assert failed.error_code == "redis_unavailable"
    assert await projection.active_namespace() is None  # never switched
    assert await projection.shadow_namespace() is None  # registration removed
    assert await projection.list_namespaces() == []  # partial shadow keys deleted
    assert await stored_hash(redis_client, legacy.location(vehicle)) == before  # untouched
    apply_probe.hook = None
    assert await latest_event(live_repository, vehicle) == events[0]


@pytest.mark.asyncio
async def test_verification_failure_blocks_activation(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 3)
    await prior_projection(live_repository, vehicle, events[0], seconds=0)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    real_verify = ProjectionRepository.verify

    async def sabotaged_verify(self: ProjectionRepository, shadow: str, has_telemetry=None):  # type: ignore[no-untyped-def]
        # Lose the vehicle from the shadow right before it is verified.
        keys = self.keys_for(shadow)
        await redis_client.delete(keys.location(vehicle))
        await redis_client.zrem(keys.geo, str(vehicle))
        return await real_verify(self, shadow, has_telemetry)

    monkeypatch.setattr(ProjectionRepository, "verify", sabotaged_verify)
    job = await jobs.create(kind="rebuild")
    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    failed = await jobs.get(job.id)
    assert failed.status is ReplayJobStatus.FAILED
    assert failed.error_code == "verification_failed"
    assert await projection.active_namespace() is None
    assert await projection.shadow_namespace() is None
    assert await latest_event(live_repository, vehicle) == events[0]


@pytest.mark.asyncio
async def test_redis_only_vehicles_without_telemetry_are_dropped_not_blocking(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 2)
    ghost = await create_vehicle_record(db_session_factory)  # exists, has no telemetry
    await prior_projection(live_repository, ghost, uuid4(), seconds=0)

    job = await jobs.create(kind="rebuild")
    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    assert (await jobs.get(job.id)).status is ReplayJobStatus.COMPLETED
    assert await latest_event(live_repository, vehicle) == events[-1]
    assert await live_repository.latest(ghost) is None  # unjustified state dropped


@pytest.mark.asyncio
async def test_only_one_rebuild_may_be_active(
    jobs: JobTracker,
) -> None:
    first = await jobs.create(kind="rebuild")
    with pytest.raises(ConflictError, match="identical replay job"):
        await jobs.create(kind="rebuild")
    await jobs.cancel(first.id)
    await jobs.create(kind="rebuild")


@pytest.mark.asyncio
async def test_cancelled_rebuild_discards_its_shadow(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 8)
    await prior_projection(live_repository, vehicle, events[0], seconds=0)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    job = await jobs.create(kind="rebuild", batch_size=2)

    async def cancel_mid_rebuild(
        repository: LiveLocationRepository, write: LiveLocationWrite
    ) -> None:
        if repository.namespace is not None and write.event_id == events[1]:
            await jobs.cancel(job.id)

    apply_probe.hook = cancel_mid_rebuild
    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    assert (await jobs.get(job.id)).status is ReplayJobStatus.CANCELLED
    assert await projection.active_namespace() is None
    assert await projection.shadow_namespace() is None
    assert await projection.list_namespaces() == []
    apply_probe.hook = None
    assert await latest_event(live_repository, vehicle) == events[0]


@pytest.mark.asyncio
async def test_crashed_rebuild_resumes_with_its_shadow_and_completes(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 7)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    job = await jobs.create(kind="rebuild", batch_size=2)

    async def crash(repository: LiveLocationRepository, write: LiveLocationWrite) -> None:
        if repository.namespace is not None and write.event_id == events[4]:
            raise SimulatedCrash

    apply_probe.hook = crash
    with pytest.raises(SimulatedCrash):
        await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    crashed = await jobs.get(job.id)
    shadow = crashed.target_namespace
    assert shadow is not None and crashed.phase == "replay"
    assert await projection.shadow_namespace() == shadow  # still dual-writing
    assert await projection.active_namespace() is None
    # Live traffic while the rebuild worker is dead still reaches the shadow.
    newer = ordered_event_ids(1)[0]
    await live_repository.apply(live_write(vehicle, newer, seconds=900))

    apply_probe.hook = None
    apply_probe.calls.clear()
    await jobs.expire_lease(job.id)
    await make_runner(
        replay_settings, db_session_factory, redis_client, worker_id="worker-b"
    ).run_next()

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED, done.error_message
    assert done.target_namespace == shadow  # resumed, not restarted
    assert await projection.active_namespace() == shadow
    # The replay phase continued from the last persisted checkpoint: the crash happened
    # in the batch that starts at events[3] or events[4] (batch size 2). Later calls are
    # the catch-up phase, which deliberately re-applies recently received rows.
    replayed = apply_probe.pinned_events()
    assert replayed[0] in (events[3], events[4])
    assert events[-1] in replayed
    assert await latest_event(live_repository, vehicle) == newer


@pytest.mark.asyncio
async def test_rebuild_restarts_when_the_shadow_registration_was_lost(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 5)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    job = await jobs.create(kind="rebuild", batch_size=2)

    async def crash(repository: LiveLocationRepository, write: LiveLocationWrite) -> None:
        if repository.namespace is not None and write.event_id == events[3]:
            raise SimulatedCrash

    apply_probe.hook = crash
    with pytest.raises(SimulatedCrash):
        await make_runner(replay_settings, db_session_factory, redis_client).run_next()
    abandoned = (await jobs.get(job.id)).target_namespace
    assert abandoned is not None
    # Redis lost the pointer (e.g. restored from an older snapshot).
    await redis_client.delete(f"{replay_settings.redis_key_prefix}:projection:shadow")

    apply_probe.hook = None
    apply_probe.calls.clear()
    await jobs.expire_lease(job.id)
    await make_runner(
        replay_settings, db_session_factory, redis_client, worker_id="worker-b"
    ).run_next()

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED, done.error_message
    assert done.target_namespace != abandoned  # started over in a fresh namespace
    replayed = apply_probe.pinned_events()
    # Started over: rows that were already checkpointed before the crash are replayed.
    assert set(events) <= set(replayed)
    assert await projection.list_namespaces() == [done.target_namespace]  # old one swept
    assert await latest_event(live_repository, vehicle) == events[-1]


@pytest.mark.asyncio
async def test_crash_right_after_activation_resumes_with_cleanup_only(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 4)
    await prior_projection(live_repository, vehicle, events[0], seconds=0)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    legacy = LiveLocationKeys(replay_settings.redis_key_prefix)
    real_activate = ProjectionRepository.activate

    async def activate_then_die(self: ProjectionRepository, namespace: str):  # type: ignore[no-untyped-def]
        await real_activate(self, namespace)
        raise SimulatedCrash

    monkeypatch.setattr(ProjectionRepository, "activate", activate_then_die)
    job = await jobs.create(kind="rebuild", batch_size=2)
    with pytest.raises(SimulatedCrash):
        await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    namespace = (await jobs.get(job.id)).target_namespace
    assert await projection.active_namespace() == namespace  # switched before the crash
    assert await redis_client.exists(legacy.geo) == 1  # old data not yet cleaned

    monkeypatch.setattr(ProjectionRepository, "activate", real_activate)
    apply_probe.calls.clear()
    await jobs.expire_lease(job.id)
    await make_runner(
        replay_settings, db_session_factory, redis_client, worker_id="worker-b"
    ).run_next()

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED
    assert apply_probe.calls == []  # nothing replayed again
    assert await projection.active_namespace() == namespace
    assert await redis_client.exists(legacy.geo) == 0  # cleanup finished
    assert await latest_event(live_repository, vehicle) == events[-1]


@pytest.mark.asyncio
async def test_incremental_replay_during_a_rebuild_reaches_the_shadow_too(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 3)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    shadow = uuid4().hex[:16]
    assert await projection.register_shadow(shadow)

    job = await jobs.create(vehicle_id=str(vehicle))
    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    assert (await jobs.get(job.id)).status is ReplayJobStatus.COMPLETED
    shadow_keys = LiveLocationKeys(replay_settings.redis_key_prefix, shadow)
    assert await stored_field(redis_client, shadow_keys.location(vehicle), "event_id") == str(
        events[-1]
    )
    assert await latest_event(live_repository, vehicle) == events[-1]
    await projection.discard_shadow(shadow)
