"""Real PostgreSQL + Redis integration tests for the GPS replay worker.

Run with the Compose services and a migrated database::

    docker compose up -d postgres redis
    alembic upgrade head
    pytest -m postgres_redis tests/integration/test_gps_replay.py

Each test seeds durable telemetry at a far-future timestamp, replays it through
the real worker into an isolated Redis key namespace and verifies the
projection with the real repository. ``LiveLocationRepository.apply`` is
wrapped (it still runs the real Lua compare-and-set) so a test can see exactly
which events were applied, inject failures, or act "between" two events.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from pydantic import SecretStr
from redis.asyncio import Redis
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.infrastructure.redis import RedisClient, create_redis_client, ensure_redis_ready
from app.models import GpsTelemetry
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.live_location import LiveLocationRepository, LiveLocationStoreError
from app.schemas.live_location import LiveLocationWrite, LocationUpdateOutcome
from app.workers import gps_replay
from tests.integration.conftest import SeedRows
from tests.integration.db_helpers import (
    create_shipment_record,
    create_vehicle_record,
    make_telemetry_row,
    ordered_event_ids,
)

pytestmark = pytest.mark.postgres_redis

BASE = datetime(2099, 1, 1, 12, 0, tzinfo=UTC)

# Captured before any test patches the class, so repeated runs in one test
# never nest instrumentation.
_REAL_APPLY = LiveLocationRepository.apply

Apply = Callable[[LiveLocationWrite], Awaitable[LocationUpdateOutcome]]
ApplyHook = Callable[[LiveLocationWrite, Apply], Awaitable[LocationUpdateOutcome]]


@dataclass
class RunState:
    """What happened inside the worker during one run."""

    processed: list[UUID] = field(default_factory=list)
    outcomes: list[tuple[UUID, LocationUpdateOutcome]] = field(default_factory=list)
    failed: list[UUID] = field(default_factory=list)
    checked_out_during_apply: list[int] = field(default_factory=list)
    redis_closed: bool = False
    engine_disposed: bool = False
    resources: gps_replay.ReplayResources | None = None

    @property
    def applied(self) -> list[UUID]:
        return [e for e, outcome in self.outcomes if outcome is LocationUpdateOutcome.APPLIED]

    def outcome_set(self) -> set[LocationUpdateOutcome]:
        return {outcome for _, outcome in self.outcomes}


async def run_replay(
    monkeypatch: pytest.MonkeyPatch,
    settings: Settings,
    argv: list[str],
    *,
    state: RunState | None = None,
    apply_hook: ApplyHook | None = None,
) -> tuple[int, RunState]:
    """Run the worker against real services and return ``(exit_code, state)``."""
    run_state = state if state is not None else RunState()
    real_build = gps_replay.build_resources
    real_dispose = AsyncEngine.dispose
    real_close = RedisClient.close

    def build(settings_arg: Settings) -> gps_replay.ReplayResources:
        run_state.resources = real_build(settings_arg)
        return run_state.resources

    async def observe_dispose(engine: AsyncEngine, close: bool = True) -> None:
        if run_state.resources is not None and engine is run_state.resources.engine:
            run_state.engine_disposed = True
        await real_dispose(engine, close=close)

    async def observe_close(client: RedisClient) -> None:
        if run_state.resources is not None and client is run_state.resources.redis_client:
            run_state.redis_closed = True
        await real_close(client)

    async def observe_apply(
        repository: LiveLocationRepository, write: LiveLocationWrite
    ) -> LocationUpdateOutcome:
        resources = run_state.resources
        if resources is None or repository is not resources.live_location:
            return await _REAL_APPLY(repository, write)  # the test's own repository

        run_state.processed.append(write.event_id)
        run_state.checked_out_during_apply.append(resources.engine.pool.checkedout())  # type: ignore[attr-defined]

        async def real(item: LiveLocationWrite) -> LocationUpdateOutcome:
            return await _REAL_APPLY(repository, item)

        try:
            outcome = await (apply_hook(write, real) if apply_hook else real(write))
        except LiveLocationStoreError:
            run_state.failed.append(write.event_id)
            raise
        run_state.outcomes.append((write.event_id, outcome))
        return outcome

    monkeypatch.setattr(gps_replay, "build_resources", build)
    monkeypatch.setattr(AsyncEngine, "dispose", observe_dispose)
    monkeypatch.setattr(RedisClient, "close", observe_close)
    monkeypatch.setattr(LiveLocationRepository, "apply", observe_apply)

    options = gps_replay.options_from_args(gps_replay.build_parser().parse_args(argv))
    code = await gps_replay._run(options, settings)
    return code, run_state


def assert_released(state: RunState) -> None:
    assert state.redis_closed is True
    assert state.engine_disposed is True


@pytest_asyncio.fixture
async def redis_client() -> AsyncIterator[Redis]:
    client = create_redis_client(get_settings())
    await ensure_redis_ready(client)
    try:
        yield client
    finally:
        await client.aclose()


@pytest_asyncio.fixture
async def namespace(redis_client: Redis) -> AsyncIterator[str]:
    prefix = f"fleetpulse-test-{uuid4().hex[:12]}"
    try:
        yield prefix
    finally:
        keys = [key async for key in redis_client.scan_iter(match=f"{prefix}:*")]
        if keys:
            await redis_client.delete(*keys)


@pytest.fixture
def replay_settings(namespace: str) -> Settings:
    return get_settings().model_copy(update={"redis_key_prefix": namespace})


@pytest.fixture
def live_repository(redis_client: Redis, namespace: str) -> LiveLocationRepository:
    return LiveLocationRepository(redis_client, prefix=namespace)


async def seed_vehicle_series(
    session_factory: async_sessionmaker[AsyncSession],
    seed_rows: SeedRows,
    count: int,
    *,
    latitude: float = 52.520008,
) -> tuple[UUID, list[UUID]]:
    """Seed ``count`` rows, one second apart, for a fresh vehicle."""
    vehicle_id = await create_vehicle_record(session_factory)
    event_ids = ordered_event_ids(count)
    await seed_rows(
        [
            make_telemetry_row(
                vehicle_id,
                event_id=event_id,
                recorded_at=BASE + timedelta(seconds=index),
                latitude=latitude,
            )
            for index, event_id in enumerate(event_ids)
        ]
    )
    return vehicle_id, event_ids


async def latest_event_id(repository: LiveLocationRepository, vehicle_id: UUID) -> UUID | None:
    location = await repository.latest(vehicle_id)
    return None if location is None else location.event_id


# ---------------------------------------------------------------------------
# Limits, batching and ordering
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("rows", "batch_size", "max_events", "expected"),
    [
        pytest.param(7, 10, 3, 3, id="cap-smaller-than-batch"),
        pytest.param(6, 3, 3, 3, id="cap-equals-batch"),
        pytest.param(7, 2, 5, 5, id="cap-spans-batches-and-ends-mid-batch"),
        pytest.param(6, 2, 6, 6, id="cap-equals-row-count-on-batch-boundary"),
        pytest.param(3, 2, 99, 3, id="cap-larger-than-dataset"),
        pytest.param(3, 2, 1, 1, id="cap-of-one"),
    ],
)
async def test_max_events_never_overruns(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    rows: int,
    batch_size: int,
    max_events: int,
    expected: int,
) -> None:
    vehicle_id, event_ids = await seed_vehicle_series(db_session_factory, seed_rows, rows)

    code, state = await run_replay(
        monkeypatch,
        replay_settings,
        [
            "--vehicle-id",
            str(vehicle_id),
            "--batch-size",
            str(batch_size),
            "--max-events",
            str(max_events),
        ],
    )

    assert code == 0
    assert state.processed == event_ids[:expected]
    assert await latest_event_id(live_repository, vehicle_id) == event_ids[expected - 1]
    assert_released(state)


@pytest.mark.asyncio
async def test_equal_timestamps_are_replayed_once_in_event_id_order(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
) -> None:
    vehicle_id = await create_vehicle_record(db_session_factory)
    event_ids = ordered_event_ids(7)
    # Seven rows on one timestamp, replayed in batches of three: every batch
    # boundary falls inside a run of equal recorded_at values.
    await seed_rows(
        [make_telemetry_row(vehicle_id, event_id=e, recorded_at=BASE) for e in reversed(event_ids)]
    )

    code, state = await run_replay(
        monkeypatch,
        replay_settings,
        ["--vehicle-id", str(vehicle_id), "--batch-size", "3"],
    )

    assert code == 0
    assert state.processed == event_ids
    # The Lua tie-break is event_id order, so replaying in that order applies
    # each row in turn.
    assert state.applied == event_ids
    assert await latest_event_id(live_repository, vehicle_id) == event_ids[-1]


@pytest.mark.asyncio
async def test_no_postgres_connection_is_held_while_writing_to_redis(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
) -> None:
    vehicle_id, event_ids = await seed_vehicle_series(db_session_factory, seed_rows, 5)

    code, state = await run_replay(
        monkeypatch,
        replay_settings,
        ["--vehicle-id", str(vehicle_id), "--batch-size", "2"],
    )

    assert code == 0
    assert state.processed == event_ids
    # A fresh session per batch is closed before Redis is touched.
    assert state.checked_out_during_apply == [0] * len(event_ids)


# ---------------------------------------------------------------------------
# Filters
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_vehicle_filter_replays_only_that_vehicle(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
) -> None:
    vehicle_id = await create_vehicle_record(db_session_factory)
    other_vehicle_id = await create_vehicle_record(db_session_factory)
    event_ids = ordered_event_ids(6)
    await seed_rows(
        [
            make_telemetry_row(
                vehicle_id if index % 2 == 0 else other_vehicle_id,
                event_id=event_id,
                recorded_at=BASE + timedelta(seconds=index // 2),
            )
            for index, event_id in enumerate(event_ids)
        ]
    )

    code, state = await run_replay(
        monkeypatch,
        replay_settings,
        ["--vehicle-id", str(vehicle_id), "--batch-size", "2"],
    )

    assert code == 0
    assert state.processed == [event_ids[0], event_ids[2], event_ids[4]]
    assert await latest_event_id(live_repository, vehicle_id) == event_ids[4]
    assert await live_repository.latest(other_vehicle_id) is None


@pytest.mark.asyncio
async def test_shipment_filter_replays_only_that_shipment(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
) -> None:
    first_vehicle = await create_vehicle_record(db_session_factory)
    second_vehicle = await create_vehicle_record(db_session_factory)
    shipment_id = await create_shipment_record(db_session_factory)
    other_shipment_id = await create_shipment_record(db_session_factory)
    event_ids = ordered_event_ids(5)
    layout = [
        (first_vehicle, shipment_id),
        (second_vehicle, shipment_id),
        (first_vehicle, shipment_id),
        (second_vehicle, other_shipment_id),
        (first_vehicle, None),
    ]
    await seed_rows(
        [
            make_telemetry_row(
                vehicle,
                event_id=event_ids[index],
                recorded_at=BASE + timedelta(seconds=index),
                shipment_id=shipment,
            )
            for index, (vehicle, shipment) in enumerate(layout)
        ]
    )

    code, state = await run_replay(
        monkeypatch,
        replay_settings,
        ["--shipment-id", str(shipment_id), "--batch-size", "2"],
    )

    assert code == 0
    assert state.processed == event_ids[:3]
    assert await latest_event_id(live_repository, first_vehicle) == event_ids[2]
    assert await latest_event_id(live_repository, second_vehicle) == event_ids[1]


@pytest.mark.asyncio
async def test_unfiltered_time_window_is_inclusive_and_excludes_outside_rows(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
) -> None:
    first_vehicle = await create_vehicle_record(db_session_factory)
    second_vehicle = await create_vehicle_record(db_session_factory)
    # A random day keeps the window free of rows from other tests or runs.
    window = BASE + timedelta(days=1 + uuid4().int % 20000)
    event_ids = ordered_event_ids(6)
    offsets = [-1, 0, 1, 2, 3, 4]  # seconds relative to the window start
    await seed_rows(
        [
            make_telemetry_row(
                first_vehicle if index % 2 == 0 else second_vehicle,
                event_id=event_id,
                recorded_at=window + timedelta(seconds=offset),
            )
            for index, (event_id, offset) in enumerate(zip(event_ids, offsets, strict=True))
        ]
    )

    code, state = await run_replay(
        monkeypatch,
        replay_settings,
        [
            "--from",
            window.isoformat(),
            "--to",
            (window + timedelta(seconds=3)).isoformat(),
            "--batch-size",
            "2",
        ],
    )

    assert code == 0
    # Both bounds are inclusive; the rows at -1s and +4s are outside.
    assert state.processed == event_ids[1:5]


@pytest.mark.asyncio
async def test_empty_dataset_succeeds_and_reports_zero_counters(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    caplog: pytest.LogCaptureFixture,
) -> None:
    vehicle_id = await create_vehicle_record(db_session_factory)

    with caplog.at_level(logging.INFO, logger="app.workers.gps_replay"):
        code, state = await run_replay(
            monkeypatch, replay_settings, ["--vehicle-id", str(vehicle_id)]
        )

    assert code == 0
    assert state.processed == []
    assert "batches=0 scanned=0 applied=0 unchanged=0 stale=0 rejected=0" in caplog.text
    assert_released(state)


# ---------------------------------------------------------------------------
# Idempotency and ordering safety
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_replaying_twice_is_idempotent(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    caplog: pytest.LogCaptureFixture,
) -> None:
    vehicle_id, event_ids = await seed_vehicle_series(db_session_factory, seed_rows, 5)
    argv = ["--vehicle-id", str(vehicle_id), "--batch-size", "2"]

    first_code, first_state = await run_replay(monkeypatch, replay_settings, argv)
    first_location = await live_repository.latest(vehicle_id)
    with caplog.at_level(logging.INFO, logger="app.workers.gps_replay"):
        second_code, second_state = await run_replay(monkeypatch, replay_settings, argv)
    second_location = await live_repository.latest(vehicle_id)

    assert (first_code, second_code) == (0, 0)
    assert first_state.applied == event_ids
    assert second_state.processed == event_ids
    assert second_state.applied == []
    # The newest event is an exact duplicate; every older one loses the
    # compare-and-set. Nothing in Redis is rewritten.
    assert second_state.outcome_set() == {
        LocationUpdateOutcome.DUPLICATE,
        LocationUpdateOutcome.STALE,
    }
    assert second_state.outcomes[-1][1] is LocationUpdateOutcome.DUPLICATE
    assert "scanned=5 applied=0 unchanged=1 stale=4 rejected=0" in caplog.text
    assert first_location == second_location


@pytest.mark.asyncio
async def test_older_telemetry_never_overwrites_a_newer_live_location(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
) -> None:
    vehicle_id, event_ids = await seed_vehicle_series(db_session_factory, seed_rows, 3)
    newer_id = ordered_event_ids(1)[0]
    newer = LiveLocationWrite(
        vehicle_id=vehicle_id,
        event_id=newer_id,
        latitude=48.1372,
        longitude=11.5756,
        speed_kmh=10.0,
        heading=45.0,
        recorded_at=BASE + timedelta(minutes=10),
        received_at=BASE + timedelta(minutes=10, seconds=1),
    )
    assert await live_repository.apply(newer) is LocationUpdateOutcome.APPLIED

    code, state = await run_replay(
        monkeypatch,
        replay_settings,
        ["--vehicle-id", str(vehicle_id), "--batch-size", "2"],
    )

    assert code == 0
    assert state.processed == event_ids
    assert state.outcome_set() == {LocationUpdateOutcome.STALE}
    location = await live_repository.latest(vehicle_id)
    assert location is not None
    assert location.event_id == newer_id
    assert location.latitude == pytest.approx(48.1372)


@pytest.mark.asyncio
async def test_live_ingestion_during_replay_wins_over_older_replayed_rows(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
) -> None:
    vehicle_id, event_ids = await seed_vehicle_series(db_session_factory, seed_rows, 6)
    live_id = ordered_event_ids(1)[0]
    live_write = LiveLocationWrite(
        vehicle_id=vehicle_id,
        event_id=live_id,
        latitude=48.1372,
        longitude=11.5756,
        speed_kmh=10.0,
        heading=None,
        recorded_at=BASE + timedelta(minutes=5),
        received_at=BASE + timedelta(minutes=5),
    )

    async def ingest_live_event_midway(
        write: LiveLocationWrite, original: Apply
    ) -> LocationUpdateOutcome:
        # The Kafka worker projects a newer event while replay is between rows.
        if write.event_id == event_ids[3]:
            assert await live_repository.apply(live_write) is LocationUpdateOutcome.APPLIED
        return await original(write)

    code, state = await run_replay(
        monkeypatch,
        replay_settings,
        ["--vehicle-id", str(vehicle_id), "--batch-size", "2"],
        apply_hook=ingest_live_event_midway,
    )

    assert code == 0
    assert state.processed == event_ids
    assert state.applied == event_ids[:3]
    assert [o for e, o in state.outcomes if e in event_ids[3:]] == [LocationUpdateOutcome.STALE] * 3
    assert await latest_event_id(live_repository, vehicle_id) == live_id


# ---------------------------------------------------------------------------
# Failure, recovery and cleanup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_redis_failure_aborts_and_a_rerun_recovers(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    caplog: pytest.LogCaptureFixture,
) -> None:
    vehicle_id, event_ids = await seed_vehicle_series(db_session_factory, seed_rows, 5)
    target = event_ids[2]
    argv = ["--vehicle-id", str(vehicle_id), "--batch-size", "2"]

    async def fail_on_target(write: LiveLocationWrite, original: Apply) -> LocationUpdateOutcome:
        if write.event_id == target:
            raise LiveLocationStoreError("simulated Redis outage")
        return await original(write)

    with caplog.at_level(logging.INFO, logger="app.workers.gps_replay"):
        code, state = await run_replay(
            monkeypatch, replay_settings, argv, apply_hook=fail_on_target
        )

    assert code == 1
    assert state.processed == event_ids[:3]
    assert state.failed == [target]
    assert_released(state)
    assert str(target) in caplog.text
    assert "scanned=2 applied=2" in caplog.text  # the failed event is not counted
    assert await latest_event_id(live_repository, vehicle_id) == event_ids[1]

    # The cursor is in memory only: the rerun starts from the beginning, the
    # already-applied rows lose the compare-and-set, and the failed row applies.
    code, retry = await run_replay(monkeypatch, replay_settings, argv)

    assert code == 0
    assert retry.processed == event_ids
    assert retry.applied == event_ids[2:]
    assert_released(retry)
    assert await latest_event_id(live_repository, vehicle_id) == event_ids[-1]


@pytest.mark.asyncio
async def test_unreachable_redis_fails_fast_without_leaking_the_url(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    caplog: pytest.LogCaptureFixture,
) -> None:
    vehicle_id, _ = await seed_vehicle_series(db_session_factory, seed_rows, 2)
    broken = replay_settings.model_copy(
        update={
            "redis_url": SecretStr("redis://:s3cret-pw@127.0.0.1:1/0"),
            "redis_connect_timeout_seconds": 0.5,
        }
    )

    with caplog.at_level(logging.DEBUG):
        code, state = await run_replay(monkeypatch, broken, ["--vehicle-id", str(vehicle_id)])

    assert code == 1
    assert state.processed == []
    assert_released(state)
    assert "s3cret-pw" not in caplog.text
    assert "127.0.0.1:1" not in caplog.text


@pytest.mark.asyncio
async def test_unreachable_postgres_fails_fast_without_leaking_the_url(
    monkeypatch: pytest.MonkeyPatch,
    replay_settings: Settings,
    caplog: pytest.LogCaptureFixture,
) -> None:
    broken = replay_settings.model_copy(
        update={
            "database_url": SecretStr("postgresql+asyncpg://user:s3cret-pw@127.0.0.1:1/none"),
            "db_connect_timeout_seconds": 0.5,
        }
    )

    with caplog.at_level(logging.DEBUG):
        code, state = await run_replay(monkeypatch, broken, [])

    assert code == 1
    assert state.processed == []
    assert_released(state)
    assert "s3cret-pw" not in caplog.text
    assert "127.0.0.1:1" not in caplog.text


@pytest.mark.asyncio
async def test_postgres_failure_mid_run_aborts_after_the_applied_batches(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
) -> None:
    vehicle_id, event_ids = await seed_vehicle_series(db_session_factory, seed_rows, 4)
    real_list = GpsTelemetryRepository.list_replay_batch
    calls = 0

    async def fail_second_read(self: GpsTelemetryRepository, **kwargs: Any) -> list[GpsTelemetry]:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise OperationalError("SELECT", {}, Exception("simulated read failure"))
        return await real_list(self, **kwargs)

    monkeypatch.setattr(GpsTelemetryRepository, "list_replay_batch", fail_second_read)

    code, state = await run_replay(
        monkeypatch,
        replay_settings,
        ["--vehicle-id", str(vehicle_id), "--batch-size", "2"],
    )

    assert code == 1
    assert calls == 2
    # The first batch was applied; the worker stopped instead of treating the
    # failed read as "no more rows".
    assert state.processed == event_ids[:2]
    assert_released(state)
    assert await latest_event_id(live_repository, vehicle_id) == event_ids[1]


@pytest.mark.asyncio
async def test_cancellation_releases_resources_and_leaves_redis_consistent(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
) -> None:
    vehicle_id, event_ids = await seed_vehicle_series(db_session_factory, seed_rows, 3)

    async def cancel_on_second(write: LiveLocationWrite, original: Apply) -> LocationUpdateOutcome:
        if write.event_id == event_ids[1]:
            raise asyncio.CancelledError
        return await original(write)

    state = RunState()
    with pytest.raises(asyncio.CancelledError):
        await run_replay(
            monkeypatch,
            replay_settings,
            ["--vehicle-id", str(vehicle_id), "--batch-size", "2"],
            state=state,
            apply_hook=cancel_on_second,
        )

    assert state.processed == event_ids[:2]
    assert state.failed == []
    assert_released(state)
    assert await latest_event_id(live_repository, vehicle_id) == event_ids[0]

    # A rerun finishes the job: cancellation corrupted nothing.
    code, retry = await run_replay(
        monkeypatch, replay_settings, ["--vehicle-id", str(vehicle_id), "--batch-size", "2"]
    )
    assert code == 0
    assert await latest_event_id(live_repository, vehicle_id) == event_ids[-1]
    assert_released(retry)


# ---------------------------------------------------------------------------
# Unexpected data
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_event_redis_cannot_store_is_skipped_and_reported(
    monkeypatch: pytest.MonkeyPatch,
    db_session_factory: async_sessionmaker[AsyncSession],
    replay_settings: Settings,
    seed_rows: SeedRows,
    live_repository: LiveLocationRepository,
    redis_client: Redis,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Latitude 89 is valid GPS data but outside the Redis GEO range."""
    vehicle_id = await create_vehicle_record(db_session_factory)
    polar_vehicle_id = await create_vehicle_record(db_session_factory)
    window = BASE + timedelta(days=1 + uuid4().int % 20000)
    event_ids = ordered_event_ids(4)
    await seed_rows(
        [
            make_telemetry_row(vehicle_id, event_id=event_ids[0], recorded_at=window),
            make_telemetry_row(
                polar_vehicle_id,
                event_id=event_ids[1],
                recorded_at=window + timedelta(seconds=1),
                latitude=89.0,
            ),
            make_telemetry_row(
                vehicle_id, event_id=event_ids[2], recorded_at=window + timedelta(seconds=2)
            ),
            make_telemetry_row(
                polar_vehicle_id,
                event_id=event_ids[3],
                recorded_at=window + timedelta(seconds=3),
                latitude=-89.0,
            ),
        ]
    )

    with caplog.at_level(logging.INFO, logger="app.workers.gps_replay"):
        code, state = await run_replay(
            monkeypatch,
            replay_settings,
            [
                "--from",
                window.isoformat(),
                "--to",
                (window + timedelta(seconds=3)).isoformat(),
                "--batch-size",
                "2",
            ],
        )

    # The run keeps going past the unstorable events but reports failure.
    assert code == 1
    assert event_ids[1] in state.processed
    assert event_ids[3] in state.processed
    assert "rejected=2" in caplog.text
    assert await latest_event_id(live_repository, vehicle_id) == event_ids[2]
    # Nothing partial was written for the rejected vehicle.
    assert await live_repository.latest(polar_vehicle_id) is None
    assert await redis_client.exists(live_repository.keys.location(polar_vehicle_id)) == 0
