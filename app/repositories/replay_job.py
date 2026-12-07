"""PostgreSQL persistence and lease coordination for replay jobs.

Coordination is entirely database-level:

- ``claim_next`` uses ``SELECT ... FOR UPDATE SKIP LOCKED`` so concurrent
  workers never claim the same row, and it also takes over a ``running`` job
  whose lease has expired (its worker crashed or stalled).
- Every progress write is *fenced*: it only applies while the row is still
  ``running``, ``locked_by`` equals the writer **and** ``attempts`` equals the
  attempt number the writer was handed at claim time. ``attempts`` grows on every
  claim, so it is a monotonic fencing token: even a zombie that shares its
  ``worker_id`` with its successor (a fixed ``--worker-id``) is rejected with
  :class:`LeaseLostError` instead of overwriting it.
- A partial unique index (``uq_replay_jobs_active_scope``) rejects a second
  queued/running job for the same kind and scope.
"""

from datetime import timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.models.enums import ReplayJobKind, ReplayJobStatus
from app.models.replay_job import ReplayJob


class LeaseLostError(Exception):
    """The worker no longer owns the job (lease expired or job was taken over)."""


class ReplayJobRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, job: ReplayJob) -> None:
        self._session.add(job)

    async def get(self, job_id: UUID, *, for_update: bool = False) -> ReplayJob | None:
        statement = select(ReplayJob).where(ReplayJob.id == job_id)
        if for_update:
            statement = statement.with_for_update()
        result = await self._session.execute(statement)
        return result.scalar_one_or_none()

    async def list(
        self,
        *,
        status: ReplayJobStatus | None,
        kind: ReplayJobKind | None,
        offset: int,
        limit: int,
    ) -> tuple[list[ReplayJob], int]:
        filters: list[ColumnElement[bool]] = []
        if status is not None:
            filters.append(ReplayJob.status == status)
        if kind is not None:
            filters.append(ReplayJob.kind == kind)
        total = await self._session.scalar(
            select(func.count()).select_from(ReplayJob).where(*filters)
        )
        result = await self._session.execute(
            select(ReplayJob)
            .where(*filters)
            .order_by(ReplayJob.created_at.desc(), ReplayJob.id)
            .offset(offset)
            .limit(limit)
        )
        return list(result.scalars().all()), int(total or 0)

    async def claim_next(self, worker_id: str, lease_seconds: int) -> ReplayJob | None:
        """Claim the oldest runnable job for ``worker_id``, or ``None``.

        Runnable means queued and past ``not_before``, or running with an
        expired lease. ``SKIP LOCKED`` lets concurrent workers pass over rows
        another claim transaction holds instead of blocking on them.
        """
        lease = timedelta(seconds=lease_seconds)
        result = await self._session.execute(
            select(ReplayJob)
            .where(
                or_(
                    and_(
                        ReplayJob.status == ReplayJobStatus.QUEUED,
                        or_(ReplayJob.not_before.is_(None), ReplayJob.not_before <= func.now()),
                    ),
                    and_(
                        ReplayJob.status == ReplayJobStatus.RUNNING,
                        ReplayJob.lease_expires_at < func.now(),
                    ),
                )
            )
            .order_by(ReplayJob.created_at, ReplayJob.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        job = result.scalar_one_or_none()
        if job is None:
            return None
        job.status = ReplayJobStatus.RUNNING
        job.locked_by = worker_id
        job.lease_expires_at = func.now() + lease
        job.heartbeat_at = func.now()
        job.attempts = job.attempts + 1
        job.not_before = None
        if job.started_at is None:
            job.started_at = func.now()
        return job

    async def checkpoint(
        self,
        job_id: UUID,
        worker_id: str,
        attempt: int,
        lease_seconds: int,
        values: dict[str, Any],
    ) -> bool:
        """Persist progress and extend the lease; return ``cancel_requested``.

        Raises :class:`LeaseLostError` when the job is no longer running under
        ``worker_id``.
        """
        statement = (
            update(ReplayJob)
            .where(
                ReplayJob.id == job_id,
                ReplayJob.locked_by == worker_id,
                ReplayJob.attempts == attempt,
                ReplayJob.status == ReplayJobStatus.RUNNING,
            )
            .values(
                **values,
                lease_expires_at=func.now() + timedelta(seconds=lease_seconds),
                heartbeat_at=func.now(),
            )
            .returning(ReplayJob.cancel_requested)
            .execution_options(synchronize_session=False)
        )
        row = (await self._session.execute(statement)).first()
        if row is None:
            raise LeaseLostError("replay job is no longer owned by this worker")
        return bool(row[0])

    async def finish(
        self,
        job_id: UUID,
        worker_id: str,
        attempt: int,
        status: ReplayJobStatus,
        *,
        error_code: str | None = None,
        error_message: str | None = None,
        values: dict[str, Any] | None = None,
    ) -> None:
        """Move a running job to a terminal state and release the lease."""
        if not status.is_terminal:
            raise ValueError("finish() requires a terminal status")
        statement = (
            update(ReplayJob)
            .where(
                ReplayJob.id == job_id,
                ReplayJob.locked_by == worker_id,
                ReplayJob.attempts == attempt,
                ReplayJob.status == ReplayJobStatus.RUNNING,
            )
            .values(
                **(values or {}),
                status=status,
                error_code=error_code,
                error_message=_truncate(error_message),
                finished_at=func.now(),
                locked_by=None,
                lease_expires_at=None,
            )
            .returning(ReplayJob.id)
            .execution_options(synchronize_session=False)
        )
        if (await self._session.execute(statement)).first() is None:
            raise LeaseLostError("replay job is no longer owned by this worker")

    async def requeue(
        self,
        job_id: UUID,
        worker_id: str,
        attempt: int,
        *,
        delay_seconds: float,
        error_code: str | None,
        error_message: str | None,
    ) -> None:
        """Return a running job to the queue, keeping its progress.

        Used for transient failures (with a retry delay) and for a graceful
        worker shutdown (``delay_seconds=0``).
        """
        statement = (
            update(ReplayJob)
            .where(
                ReplayJob.id == job_id,
                ReplayJob.locked_by == worker_id,
                ReplayJob.attempts == attempt,
                ReplayJob.status == ReplayJobStatus.RUNNING,
            )
            .values(
                status=ReplayJobStatus.QUEUED,
                locked_by=None,
                lease_expires_at=None,
                not_before=func.now() + timedelta(seconds=delay_seconds),
                error_code=error_code,
                error_message=_truncate(error_message),
            )
            .returning(ReplayJob.id)
            .execution_options(synchronize_session=False)
        )
        if (await self._session.execute(statement)).first() is None:
            raise LeaseLostError("replay job is no longer owned by this worker")


def _truncate(message: str | None) -> str | None:
    return None if message is None else message[:500]
