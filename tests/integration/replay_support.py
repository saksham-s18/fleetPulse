"""Helpers shared by the managed replay job and projection rebuild tests."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.repositories.live_location import LiveLocationRepository
from app.schemas.live_location import LiveLocationWrite
from app.schemas.replay_job import ReplayJobCreate, ReplayJobRead
from app.services.projection_rebuild import RebuildSettings
from app.services.replay_jobs import ReplayJobService
from app.services.replay_runner import ReplayJobRunner
from tests.integration.db_helpers import (
    SeedRows,
    create_vehicle_record,
    make_telemetry_row,
    ordered_event_ids,
)

BASE = datetime(2099, 3, 1, 12, 0, tzinfo=UTC)

ApplyHook = Callable[[LiveLocationRepository, LiveLocationWrite], Awaitable[None]]


class SimulatedCrash(BaseException):
    """Models a killed process: not an ``Exception``, so no handler runs."""


@dataclass
class ApplyProbe:
    """Records every apply made through a repository and can intercept it."""

    calls: list[tuple[str | None, UUID]] = field(default_factory=list)
    hook: ApplyHook | None = None

    def events(self) -> list[UUID]:
        return [event_id for _, event_id in self.calls]

    def pinned_events(self) -> list[UUID]:
        return [event_id for ns, event_id in self.calls if ns is not None]


@dataclass
class JobTracker:
    session_factory: async_sessionmaker[AsyncSession]
    created: list[UUID] = field(default_factory=list)

    async def create(self, **fields: object) -> ReplayJobRead:
        async with self.session_factory() as session:
            job = await ReplayJobService(session).create(ReplayJobCreate.model_validate(fields))
        self.created.append(job.id)
        return job

    async def get(self, job_id: UUID) -> ReplayJobRead:
        async with self.session_factory() as session:
            return await ReplayJobService(session).get(job_id)

    async def cancel(self, job_id: UUID) -> ReplayJobRead:
        async with self.session_factory() as session:
            return await ReplayJobService(session).cancel(job_id)

    async def expire_lease(self, job_id: UUID) -> None:
        """Make a running job's lease look expired (its worker 'died')."""
        async with self.session_factory() as session:
            await session.execute(
                text(
                    "UPDATE replay_jobs SET lease_expires_at = now() - interval '1 second' "
                    "WHERE id = :id"
                ),
                {"id": job_id},
            )
            await session.commit()


def make_runner(
    settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
    client: Redis,
    *,
    worker_id: str = "worker-a",
    lease_seconds: int = 60,
    max_attempts: int = 3,
    backoff: float = 0.0,
    grace: float = 0.0,
    should_stop: Callable[[], bool] = lambda: False,
) -> ReplayJobRunner:
    return ReplayJobRunner(
        session_factory=session_factory,
        client=client,
        prefix=settings.redis_key_prefix,
        worker_id=worker_id,
        lease_seconds=lease_seconds,
        max_attempts=max_attempts,
        retry_backoff_seconds=backoff,
        rebuild_settings=RebuildSettings(catchup_margin_seconds=300, cleanup_grace_seconds=grace),
        should_stop=should_stop,
    )


async def seed_series(
    session_factory: async_sessionmaker[AsyncSession],
    seed_rows: SeedRows,
    count: int,
    *,
    vehicle_id: UUID | None = None,
    start: datetime = BASE,
) -> tuple[UUID, list[UUID]]:
    """Seed ``count`` rows one second apart for one vehicle."""
    vehicle = vehicle_id or await create_vehicle_record(session_factory)
    event_ids = ordered_event_ids(count)
    await seed_rows(
        [
            make_telemetry_row(
                vehicle, event_id=event_id, recorded_at=start + timedelta(seconds=index)
            )
            for index, event_id in enumerate(event_ids)
        ]
    )
    return vehicle, event_ids


async def latest_event(repository: LiveLocationRepository, vehicle_id: UUID) -> UUID | None:
    location = await repository.latest(vehicle_id)
    return None if location is None else location.event_id
