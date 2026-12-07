"""Managed replay jobs against real PostgreSQL and Redis.

Run with the Compose services and a migrated database::

    docker compose up -d postgres redis
    alembic upgrade head
    pytest -m postgres_redis tests/integration/test_replay_jobs.py

Covers the durable lifecycle, persisted cursor/checkpoints, crash recovery by
lease expiry, concurrent claim protection, fencing, cancellation, retries and
graceful shutdown. A "crash" is a ``BaseException`` raised inside the worker:
no handler runs and the job row is left exactly as a killed process would.
"""

from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.exceptions import ConflictError, NotFoundError
from app.models.enums import ReplayJobKind, ReplayJobStatus
from app.repositories.live_location import LiveLocationRepository, LiveLocationStoreError
from app.repositories.replay_job import LeaseLostError, ReplayJobRepository
from app.schemas.live_location import LiveLocationWrite
from tests.integration.db_helpers import SeedRows
from tests.integration.replay_support import (
    ApplyProbe,
    JobTracker,
    SimulatedCrash,
    latest_event,
    make_runner,
    seed_series,
)

pytestmark = pytest.mark.postgres_redis


@pytest.mark.asyncio
async def test_job_runs_to_completion_and_persists_progress(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, events = await seed_series(db_session_factory, seed_rows, 5)
    job = await jobs.create(vehicle_id=str(vehicle_id), batch_size=2)
    assert job.status is ReplayJobStatus.QUEUED
    runner = make_runner(replay_settings, db_session_factory, redis_client)

    assert await runner.run_next() is True

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED
    assert done.progress.events_scanned == 5
    assert done.progress.events_applied == 5
    assert done.progress.batches_done == 3
    assert done.progress.cursor is not None
    assert done.progress.cursor.event_id == events[-1]
    assert done.started_at is not None and done.finished_at is not None
    assert done.locked_by is None and done.lease_expires_at is None
    assert done.attempts == 1
    assert apply_probe.events() == events
    assert await latest_event(live_repository, vehicle_id) == events[-1]
    assert await runner.run_next() is False  # nothing left to claim


@pytest.mark.asyncio
async def test_crashed_worker_job_resumes_from_the_last_checkpoint(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, events = await seed_series(db_session_factory, seed_rows, 7)
    job = await jobs.create(vehicle_id=str(vehicle_id), batch_size=3)

    async def crash_in_second_batch(
        _repository: LiveLocationRepository, write: LiveLocationWrite
    ) -> None:
        if write.event_id == events[4]:
            raise SimulatedCrash

    apply_probe.hook = crash_in_second_batch
    with pytest.raises(SimulatedCrash):
        await make_runner(
            replay_settings, db_session_factory, redis_client, worker_id="worker-a"
        ).run_next()

    crashed = await jobs.get(job.id)
    assert crashed.status is ReplayJobStatus.RUNNING
    assert crashed.locked_by == "worker-a"
    # Only the first batch was checkpointed; the in-flight batch is not counted.
    assert crashed.progress.events_scanned == 3
    assert crashed.progress.cursor is not None and crashed.progress.cursor.event_id == events[2]

    # The lease is still valid, so another worker must not steal the job.
    apply_probe.hook = None
    apply_probe.calls.clear()
    second = make_runner(replay_settings, db_session_factory, redis_client, worker_id="worker-b")
    assert await second.run_next() is False

    await jobs.expire_lease(job.id)
    assert await second.run_next() is True

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED
    assert done.attempts == 2
    assert done.progress.events_scanned == 7  # 3 checkpointed + 4 resumed, no double count
    # Resumed after the checkpoint: batch one was not replayed again.
    assert apply_probe.events() == events[3:]
    assert await latest_event(live_repository, vehicle_id) == events[-1]


@pytest.mark.asyncio
async def test_two_workers_never_execute_the_same_job(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, events = await seed_series(db_session_factory, seed_rows, 6)
    await jobs.create(vehicle_id=str(vehicle_id), batch_size=2)

    async def slow(_repository: LiveLocationRepository, _write: LiveLocationWrite) -> None:
        await asyncio.sleep(0.01)  # keep the first claimant busy while the other tries

    apply_probe.hook = slow
    runners = [
        make_runner(replay_settings, db_session_factory, redis_client, worker_id=f"worker-{n}")
        for n in range(4)
    ]
    claimed = await asyncio.gather(*(runner.run_next() for runner in runners))

    assert sorted(claimed) == [False, False, False, True]
    assert apply_probe.events() == events  # processed exactly once


@pytest.mark.asyncio
async def test_concurrent_workers_split_distinct_jobs(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
) -> None:
    first_vehicle, _ = await seed_series(db_session_factory, seed_rows, 3)
    second_vehicle, _ = await seed_series(db_session_factory, seed_rows, 3)
    first = await jobs.create(vehicle_id=str(first_vehicle))
    second = await jobs.create(vehicle_id=str(second_vehicle))

    results = list(
        await asyncio.gather(
            make_runner(
                replay_settings, db_session_factory, redis_client, worker_id="a"
            ).run_next(),
            make_runner(
                replay_settings, db_session_factory, redis_client, worker_id="b"
            ).run_next(),
        )
    )

    assert results == [True, True]
    for job in (first, second):
        assert (await jobs.get(job.id)).status is ReplayJobStatus.COMPLETED


@pytest.mark.asyncio
async def test_identical_active_scope_is_rejected_but_different_scopes_coexist(
    db_session_factory: async_sessionmaker[AsyncSession],
    seed_rows: SeedRows,
    jobs: JobTracker,
) -> None:
    vehicle_id, _ = await seed_series(db_session_factory, seed_rows, 1)
    other_vehicle, _ = await seed_series(db_session_factory, seed_rows, 1)
    first = await jobs.create(vehicle_id=str(vehicle_id))

    with pytest.raises(ConflictError, match="identical replay job"):
        await jobs.create(vehicle_id=str(vehicle_id), batch_size=50)
    await jobs.create(vehicle_id=str(other_vehicle))

    # Once the first job is terminal the same scope may be queued again.
    await jobs.cancel(first.id)
    await jobs.create(vehicle_id=str(vehicle_id))


@pytest.mark.asyncio
async def test_unknown_vehicle_and_shipment_are_404(jobs: JobTracker) -> None:
    with pytest.raises(NotFoundError, match="Vehicle"):
        await jobs.create(vehicle_id=str(uuid4()))
    with pytest.raises(NotFoundError, match="Shipment"):
        await jobs.create(shipment_id=str(uuid4()))


@pytest.mark.asyncio
async def test_a_worker_that_lost_its_lease_is_fenced_out(
    db_session_factory: async_sessionmaker[AsyncSession],
    seed_rows: SeedRows,
    jobs: JobTracker,
) -> None:
    vehicle_id, _ = await seed_series(db_session_factory, seed_rows, 1)
    job = await jobs.create(vehicle_id=str(vehicle_id))

    async with db_session_factory() as session:
        stale = await ReplayJobRepository(session).claim_next("old-worker", 60)
        assert stale is not None
        await session.commit()
    await jobs.expire_lease(job.id)
    async with db_session_factory() as session:
        taken = await ReplayJobRepository(session).claim_next("new-worker", 60)
        assert taken is not None and taken.locked_by == "new-worker"
        await session.commit()

    async with db_session_factory() as session:
        repository = ReplayJobRepository(session)
        with pytest.raises(LeaseLostError):
            await repository.checkpoint(job.id, "old-worker", 1, 60, {"events_scanned": 99})
        with pytest.raises(LeaseLostError):
            await repository.finish(job.id, "old-worker", 1, ReplayJobStatus.COMPLETED)
        with pytest.raises(LeaseLostError):
            await repository.requeue(
                job.id, "old-worker", 1, delay_seconds=0, error_code=None, error_message=None
            )
        await session.rollback()

    current = await jobs.get(job.id)
    assert current.locked_by == "new-worker"
    assert current.progress.events_scanned == 0  # the stale write never landed


@pytest.mark.asyncio
async def test_running_job_is_cancelled_at_the_next_checkpoint(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, events = await seed_series(db_session_factory, seed_rows, 8)
    job = await jobs.create(vehicle_id=str(vehicle_id), batch_size=2)

    async def cancel_during_first_batch(
        _repository: LiveLocationRepository, write: LiveLocationWrite
    ) -> None:
        if write.event_id == events[0]:
            requested = await jobs.cancel(job.id)
            assert requested.status is ReplayJobStatus.RUNNING
            assert requested.cancel_requested is True

    apply_probe.hook = cancel_during_first_batch
    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.CANCELLED
    assert done.progress.events_scanned == 2  # stopped after the batch in flight
    assert apply_probe.events() == events[:2]
    assert done.finished_at is not None and done.locked_by is None
    with pytest.raises(ConflictError, match="already cancelled"):
        await jobs.cancel(job.id)


@pytest.mark.asyncio
async def test_queued_job_cancels_immediately_and_is_never_run(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, _ = await seed_series(db_session_factory, seed_rows, 3)
    job = await jobs.create(vehicle_id=str(vehicle_id))

    cancelled = await jobs.cancel(job.id)

    assert cancelled.status is ReplayJobStatus.CANCELLED
    assert await make_runner(replay_settings, db_session_factory, redis_client).run_next() is False
    assert apply_probe.calls == []


@pytest.mark.asyncio
async def test_cancel_requested_on_a_dead_workers_job_is_honoured_on_takeover(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, events = await seed_series(db_session_factory, seed_rows, 6)
    job = await jobs.create(vehicle_id=str(vehicle_id), batch_size=2)

    async def crash(_repository: LiveLocationRepository, write: LiveLocationWrite) -> None:
        if write.event_id == events[2]:
            raise SimulatedCrash

    apply_probe.hook = crash
    with pytest.raises(SimulatedCrash):
        await make_runner(replay_settings, db_session_factory, redis_client).run_next()
    await jobs.cancel(job.id)
    await jobs.expire_lease(job.id)
    apply_probe.hook = None
    apply_probe.calls.clear()

    await make_runner(
        replay_settings, db_session_factory, redis_client, worker_id="worker-b"
    ).run_next()

    assert (await jobs.get(job.id)).status is ReplayJobStatus.CANCELLED
    assert apply_probe.calls == []  # not a single further event was replayed


@pytest.mark.asyncio
async def test_transient_redis_failure_requeues_then_resumes_and_completes(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, events = await seed_series(db_session_factory, seed_rows, 6)
    job = await jobs.create(vehicle_id=str(vehicle_id), batch_size=2)
    failures = {"left": 1}

    async def outage(_repository: LiveLocationRepository, write: LiveLocationWrite) -> None:
        if write.event_id == events[3] and failures["left"]:
            failures["left"] -= 1
            raise LiveLocationStoreError("simulated Redis outage")

    apply_probe.hook = outage
    runner = make_runner(replay_settings, db_session_factory, redis_client)
    await runner.run_next()

    requeued = await jobs.get(job.id)
    assert requeued.status is ReplayJobStatus.QUEUED
    assert requeued.error_code == "redis_unavailable"
    assert requeued.attempts == 1
    assert requeued.progress.events_scanned == 2  # first batch survived the failure

    apply_probe.calls.clear()
    await runner.run_next()

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED
    assert done.progress.events_scanned == 6
    assert done.attempts == 2
    assert apply_probe.events() == events[2:]
    assert await latest_event(live_repository, vehicle_id) == events[-1]


@pytest.mark.asyncio
async def test_persistent_failure_exhausts_attempts_and_fails_with_a_safe_message(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, _ = await seed_series(db_session_factory, seed_rows, 3)
    job = await jobs.create(vehicle_id=str(vehicle_id))

    async def always_down(_repository: LiveLocationRepository, _write: LiveLocationWrite) -> None:
        raise LiveLocationStoreError("redis://:hunter2@host:6379 refused")

    apply_probe.hook = always_down
    runner = make_runner(replay_settings, db_session_factory, redis_client, max_attempts=2)
    assert await runner.run_next() is True
    assert (await jobs.get(job.id)).status is ReplayJobStatus.QUEUED
    assert await runner.run_next() is True

    failed = await jobs.get(job.id)
    assert failed.status is ReplayJobStatus.FAILED
    assert failed.attempts == 2
    assert failed.error_code == "redis_unavailable"
    assert failed.error_message is not None and "hunter2" not in failed.error_message
    assert failed.finished_at is not None


@pytest.mark.asyncio
async def test_retry_backoff_delays_the_next_claim(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, _ = await seed_series(db_session_factory, seed_rows, 2)
    await jobs.create(vehicle_id=str(vehicle_id))

    async def down(_repository: LiveLocationRepository, _write: LiveLocationWrite) -> None:
        raise LiveLocationStoreError("down")

    apply_probe.hook = down
    runner = make_runner(replay_settings, db_session_factory, redis_client, backoff=300.0)
    await runner.run_next()

    assert await runner.run_next() is False  # still inside the backoff window


@pytest.mark.asyncio
async def test_graceful_stop_requeues_with_progress_for_another_worker(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, events = await seed_series(db_session_factory, seed_rows, 6)
    job = await jobs.create(vehicle_id=str(vehicle_id), batch_size=2)
    stopping = {"flag": False}

    async def request_stop(_repository: LiveLocationRepository, write: LiveLocationWrite) -> None:
        if write.event_id == events[1]:
            stopping["flag"] = True

    apply_probe.hook = request_stop
    await make_runner(
        replay_settings,
        db_session_factory,
        redis_client,
        worker_id="worker-a",
        should_stop=lambda: stopping["flag"],
    ).run_next()

    paused = await jobs.get(job.id)
    assert paused.status is ReplayJobStatus.QUEUED
    assert paused.locked_by is None
    assert paused.progress.events_scanned == 2

    apply_probe.hook = None
    apply_probe.calls.clear()
    assert await make_runner(
        replay_settings, db_session_factory, redis_client, worker_id="worker-b"
    ).run_next()

    assert (await jobs.get(job.id)).status is ReplayJobStatus.COMPLETED
    assert apply_probe.events() == events[2:]
    assert await latest_event(live_repository, vehicle_id) == events[-1]


@pytest.mark.asyncio
async def test_max_events_is_honoured_across_a_resume(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, events = await seed_series(db_session_factory, seed_rows, 10)
    job = await jobs.create(vehicle_id=str(vehicle_id), batch_size=2, max_events=5)

    async def crash(_repository: LiveLocationRepository, write: LiveLocationWrite) -> None:
        if write.event_id == events[2]:
            raise SimulatedCrash

    apply_probe.hook = crash
    with pytest.raises(SimulatedCrash):
        await make_runner(replay_settings, db_session_factory, redis_client).run_next()
    await jobs.expire_lease(job.id)
    apply_probe.hook = None
    apply_probe.calls.clear()

    await make_runner(
        replay_settings, db_session_factory, redis_client, worker_id="worker-b"
    ).run_next()

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED
    assert done.progress.events_scanned == 5
    assert apply_probe.events() == events[2:5]  # 2 checkpointed + 3 resumed = the cap


@pytest.mark.asyncio
async def test_repeatedly_crashing_job_is_failed_instead_of_looping_forever(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
    apply_probe: ApplyProbe,
) -> None:
    vehicle_id, _ = await seed_series(db_session_factory, seed_rows, 3)
    job = await jobs.create(vehicle_id=str(vehicle_id))

    async def crash(_repository: LiveLocationRepository, _write: LiveLocationWrite) -> None:
        raise SimulatedCrash

    apply_probe.hook = crash
    for _ in range(2):
        with pytest.raises(SimulatedCrash):
            await make_runner(
                replay_settings, db_session_factory, redis_client, max_attempts=2
            ).run_next()
        await jobs.expire_lease(job.id)

    # Third claim: attempts (3) exceed the budget (2), so it is failed unrun.
    apply_probe.calls.clear()
    await make_runner(replay_settings, db_session_factory, redis_client, max_attempts=2).run_next()

    failed = await jobs.get(job.id)
    assert failed.status is ReplayJobStatus.FAILED
    assert failed.error_code == "attempts_exhausted"
    assert apply_probe.calls == []


@pytest.mark.asyncio
async def test_rerunning_a_scope_is_idempotent(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    jobs: JobTracker,
) -> None:
    vehicle_id, events = await seed_series(db_session_factory, seed_rows, 4)
    runner = make_runner(replay_settings, db_session_factory, redis_client)

    first = await jobs.create(vehicle_id=str(vehicle_id), batch_size=2)
    await runner.run_next()
    second = await jobs.create(vehicle_id=str(vehicle_id), batch_size=2)
    await runner.run_next()

    one, two = await jobs.get(first.id), await jobs.get(second.id)
    assert one.progress.events_applied == 4
    assert two.progress.events_applied == 0
    assert two.progress.events_unchanged + two.progress.events_stale == 4
    assert two.kind is ReplayJobKind.INCREMENTAL
    assert await latest_event(live_repository, vehicle_id) == events[-1]


@pytest.mark.asyncio
async def test_events_redis_cannot_store_complete_the_job_with_a_warning(
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    replay_settings: Settings,
    seed_rows: SeedRows,
    jobs: JobTracker,
) -> None:
    from app.models import GpsTelemetry  # local: only this test seeds a polar row
    from tests.integration.db_helpers import create_vehicle_record, make_telemetry_row

    vehicle_id = await create_vehicle_record(db_session_factory)
    await seed_rows(
        [
            make_telemetry_row(vehicle_id, event_id=uuid4(), recorded_at=_when(0), latitude=89.0),
            make_telemetry_row(vehicle_id, event_id=uuid4(), recorded_at=_when(1)),
        ]
    )
    del GpsTelemetry
    job = await jobs.create(vehicle_id=str(vehicle_id))

    await make_runner(replay_settings, db_session_factory, redis_client).run_next()

    done = await jobs.get(job.id)
    assert done.status is ReplayJobStatus.COMPLETED
    assert done.progress.events_rejected == 1
    assert done.error_code == "events_rejected"


def _when(seconds: int):  # type: ignore[no-untyped-def]
    from datetime import timedelta

    from tests.integration.replay_support import BASE

    return BASE + timedelta(days=40, seconds=seconds)
