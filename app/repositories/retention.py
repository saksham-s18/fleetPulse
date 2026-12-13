"""PostgreSQL persistence, leasing and fencing for retention runs.

Coordination is database-level, the same scheme as replay jobs:

- ``uq_retention_runs_active`` allows at most one queued or running run;
- ``claim_next`` uses ``FOR UPDATE SKIP LOCKED`` and also takes over a running
  run whose lease expired (its worker crashed or stalled);
- every write of a worker is *fenced* by ``locked_by`` **and** ``attempts`` (a
  monotonic token incremented on every claim). The runner starts each batch
  transaction with :meth:`RetentionRepository.heartbeat`, which locks the run
  row for the rest of that transaction; a worker that lost its lease therefore
  gets :class:`RetentionLeaseLostError` *before* it deletes anything, and its
  transaction is rolled back.

Two transaction-scoped advisory locks complete the picture:

- :data:`TELEMETRY_RETENTION_LOCK`: a real telemetry batch holds it
  exclusively; creating a replay job or a DLQ replay holds it *shared*
  (:func:`hold_telemetry_retention_guard`). A replay created while a batch is in
  flight therefore commits after that batch, and the next batch sees the replay
  and defers. Telemetry an active replay needs is never deleted under it.
- :data:`RETENTION_SCHEDULER_LOCK`: serializes the "is a scheduled run due?"
  decision between several retention workers.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import ColumnElement

from app.models.enums import (
    RetentionPolicyName,
    RetentionPolicyStatus,
    RetentionRunStatus,
    RetentionTrigger,
)
from app.models.retention import RetentionRun, RetentionRunPolicy

#: Advisory lock keys (64-bit). Arbitrary but fixed; ASCII "FPRETTEL"/"FPRETSCH".
TELEMETRY_RETENTION_LOCK = 0x4650_5245_5454_454C
RETENTION_SCHEDULER_LOCK = 0x4650_5245_5453_4348

_ACTIVE_RUN_STATUSES = (RetentionRunStatus.QUEUED, RetentionRunStatus.RUNNING)
_TERMINAL_RUN_STATUSES = (
    RetentionRunStatus.SUCCEEDED,
    RetentionRunStatus.FAILED,
    RetentionRunStatus.CANCELLED,
)


class RetentionLeaseLostError(Exception):
    """The worker no longer owns the run (lease expired or run taken over)."""


async def hold_telemetry_retention_guard(session: AsyncSession) -> None:
    """Take the telemetry-retention lock *shared* until the transaction ends.

    Called by every operation that creates a consumer of historical telemetry
    (replay jobs, DLQ replays). It waits only while a telemetry deletion batch
    is in flight (bounded, short transactions) and never blocks other readers.
    """
    await session.execute(select(func.pg_advisory_xact_lock_shared(TELEMETRY_RETENTION_LOCK)))


class RetentionRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------
    async def get_run(self, run_id: UUID, *, for_update: bool = False) -> RetentionRun | None:
        statement = select(RetentionRun).where(RetentionRun.id == run_id)
        if for_update:
            statement = statement.with_for_update()
        return (await self._session.execute(statement)).scalar_one_or_none()

    async def active_run(self) -> RetentionRun | None:
        return (
            await self._session.execute(
                select(RetentionRun).where(RetentionRun.status.in_(_ACTIVE_RUN_STATUSES)).limit(1)
            )
        ).scalar_one_or_none()

    async def latest_run(
        self,
        *,
        status: RetentionRunStatus | None = None,
        dry_run: bool | None = None,
        trigger: RetentionTrigger | None = None,
    ) -> RetentionRun | None:
        filters: list[ColumnElement[bool]] = []
        if status is not None:
            filters.append(RetentionRun.status == status)
        if dry_run is not None:
            filters.append(RetentionRun.dry_run.is_(dry_run))
        if trigger is not None:
            filters.append(RetentionRun.trigger == trigger)
        return (
            await self._session.execute(
                select(RetentionRun)
                .where(*filters)
                .order_by(RetentionRun.created_at.desc(), RetentionRun.id.desc())
                .limit(1)
            )
        ).scalar_one_or_none()

    async def list_runs(
        self,
        *,
        status: RetentionRunStatus | None,
        dry_run: bool | None,
        before: tuple[datetime, UUID] | None,
        limit: int,
    ) -> tuple[list[RetentionRun], bool]:
        filters: list[ColumnElement[bool]] = []
        if status is not None:
            filters.append(RetentionRun.status == status)
        if dry_run is not None:
            filters.append(RetentionRun.dry_run.is_(dry_run))
        if before is not None:
            timestamp, run_id = before
            filters.append(
                or_(
                    RetentionRun.created_at < timestamp,
                    and_(RetentionRun.created_at == timestamp, RetentionRun.id < run_id),
                )
            )
        rows = list(
            (
                await self._session.execute(
                    select(RetentionRun)
                    .where(*filters)
                    .order_by(RetentionRun.created_at.desc(), RetentionRun.id.desc())
                    .limit(limit + 1)
                )
            )
            .scalars()
            .all()
        )
        return rows[:limit], len(rows) > limit

    async def last_completed_policies(self) -> dict[RetentionPolicyName, datetime]:
        """Newest finish time of a *real* (non-dry) completed policy, per policy."""
        rows = await self._session.execute(
            select(RetentionRunPolicy.policy, func.max(RetentionRunPolicy.finished_at))
            .join(RetentionRun, RetentionRun.id == RetentionRunPolicy.run_id)
            .where(
                RetentionRun.dry_run.is_(False),
                RetentionRunPolicy.status.in_(
                    (RetentionPolicyStatus.COMPLETED, RetentionPolicyStatus.TRUNCATED)
                ),
                RetentionRunPolicy.finished_at.is_not(None),
            )
            .group_by(RetentionRunPolicy.policy)
        )
        return {policy: finished for policy, finished in rows.all() if finished is not None}

    # ------------------------------------------------------------------
    # Creation
    # ------------------------------------------------------------------
    def add_run(self, run: RetentionRun) -> None:
        self._session.add(run)

    async def scheduled_run_due(self, interval_seconds: int) -> bool:
        """``True`` when no run is active and no scheduled run started recently.

        Must be called inside a transaction holding
        :data:`RETENTION_SCHEDULER_LOCK` so two workers cannot both decide yes.
        """
        await self._session.execute(select(func.pg_advisory_xact_lock(RETENTION_SCHEDULER_LOCK)))
        if await self.active_run() is not None:
            return False
        recent = await self._session.scalar(
            select(func.count())
            .select_from(RetentionRun)
            .where(
                RetentionRun.trigger == RetentionTrigger.SCHEDULED,
                RetentionRun.dry_run.is_(False),
                RetentionRun.created_at > func.now() - timedelta(seconds=interval_seconds),
            )
        )
        return not recent

    # ------------------------------------------------------------------
    # Leasing
    # ------------------------------------------------------------------
    async def claim_next(self, worker_id: str, lease_seconds: int) -> RetentionRun | None:
        """Claim the queued run, or take over a running run whose lease expired."""
        result = await self._session.execute(
            select(RetentionRun)
            .where(
                or_(
                    RetentionRun.status == RetentionRunStatus.QUEUED,
                    and_(
                        RetentionRun.status == RetentionRunStatus.RUNNING,
                        RetentionRun.lease_expires_at < func.now(),
                    ),
                )
            )
            .order_by(RetentionRun.created_at, RetentionRun.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        run = result.scalar_one_or_none()
        if run is None:
            return None
        run.status = RetentionRunStatus.RUNNING
        run.locked_by = worker_id
        run.lease_expires_at = func.now() + timedelta(seconds=lease_seconds)
        run.heartbeat_at = func.now()
        run.attempts = run.attempts + 1
        if run.started_at is None:
            run.started_at = func.now()
        return run

    def _fenced(self, run_id: UUID, worker_id: str, attempt: int) -> ColumnElement[bool]:
        return and_(
            RetentionRun.id == run_id,
            RetentionRun.locked_by == worker_id,
            RetentionRun.attempts == attempt,
            RetentionRun.status == RetentionRunStatus.RUNNING,
        )

    async def heartbeat(
        self, run_id: UUID, worker_id: str, attempt: int, *, lease_seconds: int
    ) -> bool:
        """Extend the lease, lock the run row, and return ``cancel_requested``.

        Raises :class:`RetentionLeaseLostError` when the fence no longer matches.
        """
        row = (
            await self._session.execute(
                update(RetentionRun)
                .where(self._fenced(run_id, worker_id, attempt))
                .values(
                    lease_expires_at=func.now() + timedelta(seconds=lease_seconds),
                    heartbeat_at=func.now(),
                )
                .returning(RetentionRun.cancel_requested)
                .execution_options(synchronize_session=False)
            )
        ).first()
        if row is None:
            raise RetentionLeaseLostError("the retention run is no longer owned by this worker")
        return bool(row[0])

    async def finish(
        self,
        run_id: UUID,
        worker_id: str,
        attempt: int,
        *,
        status: RetentionRunStatus,
        error_code: str | None = None,
        error_message: str | None = None,
    ) -> None:
        if not status.is_terminal:
            raise ValueError("finish requires a terminal status")
        row = (
            await self._session.execute(
                update(RetentionRun)
                .where(self._fenced(run_id, worker_id, attempt))
                .values(
                    status=status,
                    finished_at=func.now(),
                    locked_by=None,
                    lease_expires_at=None,
                    error_code=error_code,
                    error_message=error_message[:500] if error_message else None,
                    updated_at=func.now(),
                )
                .returning(RetentionRun.id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        if row is None:
            raise RetentionLeaseLostError("the retention run is no longer owned by this worker")

    async def requeue(self, run_id: UUID, worker_id: str, attempt: int) -> None:
        """Hand the run back (graceful shutdown); progress and cutoffs are kept."""
        row = (
            await self._session.execute(
                update(RetentionRun)
                .where(self._fenced(run_id, worker_id, attempt))
                .values(
                    status=RetentionRunStatus.QUEUED,
                    locked_by=None,
                    lease_expires_at=None,
                    updated_at=func.now(),
                )
                .returning(RetentionRun.id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        if row is None:
            raise RetentionLeaseLostError("the retention run is no longer owned by this worker")

    async def cancel_or_flag(self, run_id: UUID) -> RetentionRunStatus | None:
        """Cancel a queued run now, or flag a running one for its worker.

        Returns the status the run had, or ``None`` when it was already final.
        """
        cancelled = (
            await self._session.execute(
                update(RetentionRun)
                .where(RetentionRun.id == run_id, RetentionRun.status == RetentionRunStatus.QUEUED)
                .values(
                    status=RetentionRunStatus.CANCELLED,
                    cancel_requested=True,
                    finished_at=func.now(),
                    locked_by=None,
                    lease_expires_at=None,
                    updated_at=func.now(),
                )
                .returning(RetentionRun.id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        if cancelled is not None:
            await self.cancel_open_policies(run_id)
            return RetentionRunStatus.QUEUED
        flagged = (
            await self._session.execute(
                update(RetentionRun)
                .where(RetentionRun.id == run_id, RetentionRun.status == RetentionRunStatus.RUNNING)
                .values(cancel_requested=True, updated_at=func.now())
                .returning(RetentionRun.id)
                .execution_options(synchronize_session=False)
            )
        ).first()
        return RetentionRunStatus.RUNNING if flagged is not None else None

    # ------------------------------------------------------------------
    # Policy progress (always written inside a fenced transaction)
    # ------------------------------------------------------------------
    async def get_policy(
        self, run_id: UUID, policy: RetentionPolicyName
    ) -> RetentionRunPolicy | None:
        return (
            await self._session.execute(
                select(RetentionRunPolicy).where(
                    RetentionRunPolicy.run_id == run_id, RetentionRunPolicy.policy == policy
                )
            )
        ).scalar_one_or_none()

    async def freeze_cutoff(self, run_id: UUID, policy: RetentionPolicyName) -> datetime:
        """Set ``cutoff = now() - retention_days`` once; return the frozen value.

        The database clock is the single time source, so worker clock skew and
        the worker's time zone can never move the boundary.
        """
        await self._session.execute(
            update(RetentionRunPolicy)
            .where(
                RetentionRunPolicy.run_id == run_id,
                RetentionRunPolicy.policy == policy,
                RetentionRunPolicy.cutoff.is_(None),
            )
            .values(
                cutoff=func.now() - func.make_interval(0, 0, 0, RetentionRunPolicy.retention_days),
                status=RetentionPolicyStatus.RUNNING,
                started_at=func.now(),
                updated_at=func.now(),
            )
            .execution_options(synchronize_session=False)
        )
        cutoff = await self._session.scalar(
            select(RetentionRunPolicy.cutoff).where(
                RetentionRunPolicy.run_id == run_id, RetentionRunPolicy.policy == policy
            )
        )
        if cutoff is None:  # pragma: no cover - set just above
            raise RuntimeError("retention cutoff was not frozen")
        return cutoff

    async def update_policy(
        self, run_id: UUID, policy: RetentionPolicyName, values: dict[str, Any]
    ) -> None:
        values = {**values, "updated_at": func.now()}
        await self._session.execute(
            update(RetentionRunPolicy)
            .where(RetentionRunPolicy.run_id == run_id, RetentionRunPolicy.policy == policy)
            .values(**values)
            .execution_options(synchronize_session=False)
        )

    async def cancel_open_policies(self, run_id: UUID) -> None:
        await self._session.execute(
            update(RetentionRunPolicy)
            .where(
                RetentionRunPolicy.run_id == run_id,
                RetentionRunPolicy.status.in_(
                    (RetentionPolicyStatus.PENDING, RetentionPolicyStatus.RUNNING)
                ),
            )
            .values(
                status=RetentionPolicyStatus.CANCELLED,
                finished_at=func.now(),
                updated_at=func.now(),
            )
            .execution_options(synchronize_session=False)
        )


__all__ = [
    "RETENTION_SCHEDULER_LOCK",
    "TELEMETRY_RETENTION_LOCK",
    "RetentionLeaseLostError",
    "RetentionRepository",
    "hold_telemetry_retention_guard",
]
