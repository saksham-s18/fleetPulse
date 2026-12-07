"""Replay core: apply durable telemetry to a Redis projection in bounded batches.

Used by the ad-hoc CLI (``app.workers.gps_replay``) and by the managed job
runner. The loop reads one batch per short-lived PostgreSQL session, applies it
through the Redis compare-and-set, and advances a strict
``(recorded_at, event_id)`` keyset cursor. Memory is bounded by one batch.

The caller may seed the cursor and counters (to resume a persisted job) and
receives an ``on_batch`` callback after every fully applied batch, which is
where a managed job persists its checkpoint.
"""

import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.gps_telemetry import GpsTelemetry
from app.observability.metrics import REPLAY_BATCH_DURATION, REPLAY_EVENTS
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.live_location import LiveLocationRejectedError, LiveLocationStoreError
from app.schemas.live_location import LiveLocationWrite, LocationUpdateOutcome

logger = logging.getLogger(__name__)

DEFAULT_BATCH_SIZE = 100
MAX_BATCH_SIZE = 5000


class LocationApplier(Protocol):
    """The Redis side of a replay: an atomic compare-and-set per observation."""

    async def apply(self, location: LiveLocationWrite) -> LocationUpdateOutcome: ...


@dataclass(frozen=True, slots=True)
class ReplayOptions:
    """Selection and sizing of one replay."""

    vehicle_id: UUID | None = None
    shipment_id: UUID | None = None
    start: datetime | None = None
    end: datetime | None = None
    batch_size: int = DEFAULT_BATCH_SIZE
    max_events: int | None = None
    received_since: datetime | None = None


@dataclass(slots=True)
class ReplayStats:
    """Operational counters.

    ``scanned`` counts events that received an outcome, so it always equals
    ``applied + unchanged + stale + rejected``. An event whose Redis write
    failed is not counted; the abort log reports it instead.
    """

    batches: int = 0
    scanned: int = 0
    applied: int = 0
    unchanged: int = 0
    stale: int = 0
    rejected: int = 0

    def summary(self) -> str:
        return (
            f"batches={self.batches} scanned={self.scanned} applied={self.applied} "
            f"unchanged={self.unchanged} stale={self.stale} rejected={self.rejected}"
        )


class ReplayCursor:
    """Keyset cursor: the next batch starts strictly after this pair."""

    def __init__(self, recorded_at: datetime | None = None, event_id: UUID | None = None) -> None:
        if (recorded_at is None) != (event_id is None):
            raise ValueError("cursor needs both recorded_at and event_id, or neither")
        self.recorded_at = recorded_at
        self.event_id = event_id

    def advance(self, row: GpsTelemetry) -> None:
        """Move past ``row``; refuse to stand still or go backwards.

        A cursor that does not strictly advance would refetch the same rows
        forever, so it is treated as a bug and aborts the run.
        """
        if (
            self.recorded_at is not None
            and self.event_id is not None
            and (row.recorded_at, row.event_id) <= (self.recorded_at, self.event_id)
        ):
            raise RuntimeError("replay cursor did not advance")
        self.recorded_at = row.recorded_at
        self.event_id = row.event_id


BatchCallback = Callable[[ReplayCursor, ReplayStats], Awaitable[None]]


def to_live_write(row: GpsTelemetry) -> LiveLocationWrite:
    return LiveLocationWrite(
        vehicle_id=row.vehicle_id,
        event_id=row.event_id,
        latitude=row.latitude,
        longitude=row.longitude,
        speed_kmh=row.speed_kmh,
        heading=row.heading,
        recorded_at=row.recorded_at,
        received_at=row.received_at,
        shipment_id=row.shipment_id,
    )


async def _fetch_batch(
    session_factory: async_sessionmaker[AsyncSession],
    options: ReplayOptions,
    cursor: ReplayCursor,
    limit: int,
) -> list[GpsTelemetry]:
    """Read one batch in its own short-lived session.

    The session is closed (and its connection returned to the pool) before any
    Redis call, so a slow or failing Redis never pins a PostgreSQL connection
    or an open transaction.
    """
    async with session_factory() as session:
        return await GpsTelemetryRepository(session).list_replay_batch(
            vehicle_id=options.vehicle_id,
            shipment_id=options.shipment_id,
            start=options.start,
            end=options.end,
            after_recorded_at=cursor.recorded_at,
            after_event_id=cursor.event_id,
            limit=limit,
            received_since=options.received_since,
        )


async def replay(
    session_factory: async_sessionmaker[AsyncSession],
    target: LocationApplier,
    options: ReplayOptions,
    stats: ReplayStats,
    *,
    run_id: str,
    cursor: ReplayCursor | None = None,
    on_batch: BatchCallback | None = None,
) -> None:
    """Apply telemetry to ``target`` in ``(recorded_at, event_id)`` order.

    ``stats`` (and ``cursor``) are updated in place so the caller can report
    accurate counters even when the run aborts. ``options.max_events`` caps
    ``stats.scanned`` *including* anything already counted, which is what makes
    a resumed job honour its original limit. Redis failures and PostgreSQL
    errors propagate; cancellation propagates untouched.
    """
    cursor = cursor if cursor is not None else ReplayCursor()
    while True:
        limit = options.batch_size
        if options.max_events is not None:
            # Never fetch more rows than the cap still allows.
            limit = min(limit, options.max_events - stats.scanned)
        if limit < 1:
            return

        started = time.perf_counter()
        batch = await _fetch_batch(session_factory, options, cursor, limit)
        if not batch:
            return
        stats.batches += 1

        for row in batch:
            try:
                outcome = await target.apply(to_live_write(row))
            except LiveLocationRejectedError:
                stats.rejected += 1
                stats.scanned += 1
                REPLAY_EVENTS.labels("rejected").inc()
                logger.warning(
                    "Replay run_id=%s skipped event %s: Redis cannot store it", run_id, row.event_id
                )
                continue
            except LiveLocationStoreError:
                logger.error(
                    "Replay run_id=%s batch=%d aborting: Redis write failed for event %s",
                    run_id,
                    stats.batches,
                    row.event_id,
                )
                raise

            stats.scanned += 1
            if outcome is LocationUpdateOutcome.APPLIED:
                stats.applied += 1
            elif outcome is LocationUpdateOutcome.DUPLICATE:
                stats.unchanged += 1
            else:
                stats.stale += 1
            REPLAY_EVENTS.labels(outcome.value).inc()

        cursor.advance(batch[-1])
        if on_batch is not None:
            await on_batch(cursor, stats)
        REPLAY_BATCH_DURATION.observe(time.perf_counter() - started)
        logger.debug("Replay run_id=%s batch %d done: %s", run_id, stats.batches, stats.summary())
