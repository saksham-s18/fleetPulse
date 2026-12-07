"""Adversarial replay-job and rebuild scenarios (real PostgreSQL and Redis).

Run with the Compose services and a migrated database::

    docker compose up -d postgres redis
    alembic upgrade head
    pytest -m postgres_redis tests/integration/test_hardening_replay.py

These tests attack the coordination guarantees directly: a zombie worker that
shares its identity with its successor, jobs cancelled or exhausted while their
worker was dead, crashes at every rebuild stage and live writers racing the
namespace switch.
"""

from __future__ import annotations

import asyncio
from typing import Any
from uuid import UUID

import pytest
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.models.enums import ReplayJobStatus
from app.repositories.live_location import LiveLocationKeys, LiveLocationRepository
from app.repositories.projection import ProjectionRepository
from app.repositories.replay_job import LeaseLostError, ReplayJobRepository
from app.schemas.live_location import LiveLocationWrite
from app.services.projection_rebuild import RebuildExecutor, RebuildSettings
from app.services.replay_context import JobContext
from tests.integration.db_helpers import SeedRows, ordered_event_ids
from tests.integration.replay_support import (
    ApplyProbe,
    JobTracker,
    SimulatedCrash,
    latest_event,
    make_runner,
    seed_series,
)
from tests.integration.test_projection_rebuild import live_write

pytestmark = pytest.mark.postgres_redis


@pytest.mark.asyncio
async def test_a_zombie_sharing_its_worker_id_is_fenced_by_the_attempt_number(
    db_session_factory: async_sessionmaker[AsyncSession], seed_rows: SeedRows, jobs: JobTracker
) -> None:
    """``--worker-id`` pinned on two replicas must not let the old run write again."""
    vehicle_id, _ = await seed_series(db_session_factory, seed_rows, 1)
    job = await jobs.create(vehicle_id=str(vehicle_id))

    async with db_session_factory() as session:
        first = await ReplayJobRepository(session).claim_next("replay-fixed", 60)
        assert first is not None and first.attempts == 1
        await session.commit()
    await jobs.expire_lease(job.id)
    async with db_session_factory() as session:
        second = await ReplayJobRepository(session).claim_next("replay-fixed", 60)
        assert second is not None and second.attempts == 2
        await session.commit()

    async with db_session_factory() as session:
        repository = ReplayJobRepository(session)
        with pytest.raises(LeaseLostError):  # same locked_by, stale attempt
            await repository.checkpoint(job.id, "replay-fixed", 1, 60, {"events_scanned": 77})
        with pytest.raises(LeaseLostError):
            await repository.finish(job.id, "replay-fixed", 1, ReplayJobStatus.COMPLETED)
        with pytest.raises(LeaseLostError):
            await repository.requeue(
                job.id, "replay-fixed", 1, delay_seconds=0, error_code=None, error_message=None
            )
        await session.rollback()
    async with db_session_factory() as session:  # the current owner is unaffected
        await ReplayJobRepository(session).checkpoint(
            job.id, "replay-fixed", 2, 60, {"events_scanned": 3}
        )
        await session.commit()
    assert (await jobs.get(job.id)).progress.events_scanned == 3


@pytest.mark.asyncio
async def test_many_workers_racing_for_many_jobs_claim_each_job_exactly_once(
    db_session_factory: async_sessionmaker[AsyncSession], seed_rows: SeedRows, jobs: JobTracker
) -> None:
    vehicles = [(await seed_series(db_session_factory, seed_rows, 1))[0] for _ in range(5)]
    created = [await jobs.create(vehicle_id=str(vehicle)) for vehicle in vehicles]

    async def claim(worker: int) -> UUID | None:
        async with db_session_factory() as session:
            job = await ReplayJobRepository(session).claim_next(f"racer-{worker}", 60)
            await session.commit()
            return None if job is None else job.id

    claimed = await asyncio.gather(*(claim(n) for n in range(12)))

    won = [job_id for job_id in claimed if job_id is not None]
    assert sorted(won) == sorted(job.id for job in created)  # none twice, none lost


async def crash_rebuild(
    *,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
    settings: Settings,
    factory: async_sessionmaker[AsyncSession],
    client: Redis,
    events: list[UUID],
    stage: str,
) -> UUID:
    """Start a rebuild and kill its worker at ``stage``; return the job id."""
    job = await jobs.create(kind="rebuild", batch_size=2)
    pinned_seen = 0

    async def crash_in_catchup(
        repository: LiveLocationRepository, write: LiveLocationWrite
    ) -> None:
        nonlocal pinned_seen
        if repository.namespace is not None and write.event_id == events[-1]:
            pinned_seen += 1
            if pinned_seen == 2:  # the replay phase saw it once; this is catch-up
                raise SimulatedCrash

    original_verify = ProjectionRepository.verify
    original_activate = ProjectionRepository.activate

    async def dying_verify(self: ProjectionRepository, *args: Any, **kwargs: Any) -> Any:
        raise SimulatedCrash

    async def dying_activate(self: ProjectionRepository, *args: Any, **kwargs: Any) -> Any:
        raise SimulatedCrash

    patch = pytest.MonkeyPatch()
    try:
        if stage == "catchup":
            apply_probe.hook = crash_in_catchup
        elif stage == "verify":
            patch.setattr(ProjectionRepository, "verify", dying_verify)
        elif stage == "pre_activate":
            patch.setattr(ProjectionRepository, "activate", dying_activate)
        with pytest.raises(SimulatedCrash):
            await make_runner(settings, factory, client, worker_id="worker-a").run_next()
    finally:
        patch.undo()
        apply_probe.hook = None
    assert ProjectionRepository.verify is original_verify
    assert ProjectionRepository.activate is original_activate
    return job.id


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["catchup", "verify", "pre_activate"])
async def test_a_worker_killed_at_each_rebuild_stage_is_resumed_without_losing_data(
    stage: str,
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle, events = await seed_series(db_session_factory, seed_rows, 6)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    job_id = await crash_rebuild(
        jobs=jobs,
        apply_probe=apply_probe,
        settings=replay_settings,
        factory=db_session_factory,
        client=redis_client,
        events=events,
        stage=stage,
    )
    crashed = await jobs.get(job_id)
    shadow = crashed.target_namespace
    assert shadow is not None and crashed.status is ReplayJobStatus.RUNNING
    # The dead worker left its shadow registered, the live projection untouched.
    assert await projection.shadow_namespace() == shadow
    assert await projection.active_namespace() is None
    # Live traffic keeps flowing (dual-written) while nobody is rebuilding.
    newer = ordered_event_ids(1)[0]
    await live_repository.apply(live_write(vehicle, newer, seconds=900))

    await jobs.expire_lease(job_id)
    await make_runner(
        replay_settings, db_session_factory, redis_client, worker_id="worker-b"
    ).run_next()

    done = await jobs.get(job_id)
    assert done.status is ReplayJobStatus.COMPLETED, done.error_message
    assert done.target_namespace == shadow and done.attempts == 2
    assert await projection.active_namespace() == shadow
    assert await projection.shadow_namespace() is None
    assert await projection.list_namespaces() == [shadow]
    assert await latest_event(live_repository, vehicle) == newer  # nothing regressed


@pytest.mark.asyncio
async def test_cancelling_a_rebuild_whose_worker_died_discards_the_orphaned_shadow(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    """Regression: the shadow used to stay registered (dual-writing forever)."""
    _vehicle, events = await seed_series(db_session_factory, seed_rows, 6)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    job_id = await crash_rebuild(
        jobs=jobs,
        apply_probe=apply_probe,
        settings=replay_settings,
        factory=db_session_factory,
        client=redis_client,
        events=events,
        stage="verify",
    )
    assert await projection.shadow_namespace() is not None
    await jobs.cancel(job_id)  # running: only requests cancellation
    await jobs.expire_lease(job_id)

    await make_runner(
        replay_settings, db_session_factory, redis_client, worker_id="worker-b"
    ).run_next()

    assert (await jobs.get(job_id)).status is ReplayJobStatus.CANCELLED
    assert await projection.shadow_namespace() is None
    assert await projection.list_namespaces() == []
    assert await projection.active_namespace() is None


@pytest.mark.asyncio
async def test_a_rebuild_that_exhausts_its_attempts_discards_the_orphaned_shadow(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    _, events = await seed_series(db_session_factory, seed_rows, 6)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    job_id = await crash_rebuild(
        jobs=jobs,
        apply_probe=apply_probe,
        settings=replay_settings,
        factory=db_session_factory,
        client=redis_client,
        events=events,
        stage="verify",
    )
    await jobs.expire_lease(job_id)

    await make_runner(
        replay_settings, db_session_factory, redis_client, worker_id="worker-b", max_attempts=1
    ).run_next()

    failed = await jobs.get(job_id)
    assert failed.status is ReplayJobStatus.FAILED and failed.error_code == "attempts_exhausted"
    assert await projection.shadow_namespace() is None
    assert await projection.list_namespaces() == []


@pytest.mark.asyncio
async def test_a_zombie_worker_never_tears_down_its_successors_shadow(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    _, events = await seed_series(db_session_factory, seed_rows, 6)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    job_id = await crash_rebuild(
        jobs=jobs,
        apply_probe=apply_probe,
        settings=replay_settings,
        factory=db_session_factory,
        client=redis_client,
        events=events,
        stage="verify",
    )
    shadow = (await jobs.get(job_id)).target_namespace
    await jobs.expire_lease(job_id)
    async with db_session_factory() as session:  # worker-b takes over (attempt 2)
        taken = await ReplayJobRepository(session).claim_next("worker-b", 60)
        assert taken is not None and taken.attempts == 2
        await session.commit()

    # worker-a wakes up (attempt 1) and, believing it failed, tries to clean up.
    zombie_ctx = JobContext(
        job_id=job_id,
        worker_id="worker-a",
        attempt=1,
        lease_seconds=60,
        session_factory=db_session_factory,
        should_stop=lambda: False,
    )
    executor = RebuildExecutor(
        ctx=zombie_ctx,
        session_factory=db_session_factory,
        client=redis_client,
        prefix=replay_settings.redis_key_prefix,
        settings=RebuildSettings(catchup_margin_seconds=300, cleanup_grace_seconds=0),
    )
    executor.adopt(await jobs.get(job_id))
    runner = make_runner(replay_settings, db_session_factory, redis_client, worker_id="worker-a")
    await runner._abort(executor, zombie_ctx)

    assert await projection.shadow_namespace() == shadow
    assert shadow in await projection.list_namespaces()


@pytest.mark.asyncio
async def test_live_writers_racing_a_rebuild_lose_nothing_across_activation(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle, _ = await seed_series(db_session_factory, seed_rows, 12)
    projection = ProjectionRepository(redis_client, prefix=replay_settings.redis_key_prefix)
    await jobs.create(kind="rebuild", batch_size=2)
    written = ordered_event_ids(400)
    done = asyncio.Event()

    async def slow(_repository: LiveLocationRepository, _write: LiveLocationWrite) -> None:
        await asyncio.sleep(0.005)  # stretch the replay so writers overlap every phase

    apply_probe.hook = slow

    async def writer() -> int:
        count = 0
        for index, event_id in enumerate(written):
            if done.is_set():
                break
            await live_repository.apply(live_write(vehicle, event_id, seconds=1000 + index))
            count += 1
            await asyncio.sleep(0.002)
        return count

    async def rebuild() -> None:
        try:
            await make_runner(replay_settings, db_session_factory, redis_client).run_next()
        finally:
            done.set()

    count, _ = await asyncio.gather(writer(), rebuild())

    assert count > 10  # the writer genuinely overlapped the rebuild
    active = await projection.active_namespace()
    assert active is not None and await projection.shadow_namespace() is None
    assert await latest_event(live_repository, vehicle) == written[count - 1]
    assert await projection.list_namespaces() == [active]
    legacy = LiveLocationKeys(replay_settings.redis_key_prefix)
    assert await redis_client.exists(legacy.geo) == 0  # no write fell into the old layout
