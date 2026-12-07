"""Shared plumbing for executing one claimed replay job."""

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.repositories.replay_job import LeaseLostError, ReplayJobRepository
from app.services.replay import ReplayCursor, ReplayStats

logger = logging.getLogger(__name__)


class JobCancelled(Exception):
    """The job's cancellation was requested while it was running."""


class StopRequested(Exception):
    """The worker is shutting down; the job should be re-queued, not failed."""


def progress_values(cursor: ReplayCursor, stats: ReplayStats) -> dict[str, Any]:
    """Column values persisting a cursor and counters together."""
    return {
        "cursor_recorded_at": cursor.recorded_at,
        "cursor_event_id": cursor.event_id,
        "batches_done": stats.batches,
        "events_scanned": stats.scanned,
        "events_applied": stats.applied,
        "events_unchanged": stats.unchanged,
        "events_stale": stats.stale,
        "events_rejected": stats.rejected,
    }


@dataclass(slots=True)
class JobContext:
    """Fenced access to one running job's persisted state."""

    job_id: UUID
    worker_id: str
    #: Fencing token: the ``attempts`` value handed out when this worker claimed the job.
    attempt: int
    lease_seconds: int
    session_factory: async_sessionmaker[AsyncSession]
    should_stop: Callable[[], bool]

    async def checkpoint(
        self,
        values: dict[str, Any] | None = None,
        *,
        interruptible: bool = True,
    ) -> None:
        """Persist ``values``, extend the lease, then honour cancel/stop requests.

        Raises ``LeaseLostError`` when ownership was lost. With
        ``interruptible=False`` (a step that must run to completion, such as
        post-activation cleanup) cancellation and shutdown are ignored.
        """
        async with self.session_factory() as session:
            cancel_requested = await ReplayJobRepository(session).checkpoint(
                self.job_id, self.worker_id, self.attempt, self.lease_seconds, values or {}
            )
            await session.commit()
        if not interruptible:
            return
        if cancel_requested:
            raise JobCancelled
        if self.should_stop():
            raise StopRequested

    async def still_owner(self) -> bool | None:
        """Whether this worker still owns the job: ``True``/``False``, ``None`` if unknown.

        ``None`` means PostgreSQL could not answer. Callers about to undo shared
        state (a shadow projection) must only do so on ``True``: a worker that
        lost its lease must never destroy what its successor is building.
        """
        try:
            await self.checkpoint({}, interruptible=False)
        except LeaseLostError:
            return False
        except (SQLAlchemyError, OSError, TimeoutError):
            return None
        return True

    async def save_progress(
        self,
        cursor: ReplayCursor,
        stats: ReplayStats,
        **extra: Any,
    ) -> None:
        await self.checkpoint({**progress_values(cursor, stats), **extra})
