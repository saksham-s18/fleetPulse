"""Claim and execute managed replay jobs.

One :class:`ReplayJobRunner` belongs to one worker process. ``run_next``
claims a job under a lease, executes it with periodic fenced checkpoints, and
always leaves the job in a coherent state:

- finished -> ``completed`` / ``cancelled`` / ``failed``;
- transient failure (Redis/PostgreSQL unavailable) -> back to ``queued`` with
  a retry delay while attempts remain, ``failed`` afterwards;
- graceful shutdown -> back to ``queued`` immediately, progress kept;
- hard crash -> nothing is written; the lease expires and another worker
  resumes from the last checkpoint.

Replay is idempotent (Redis compare-and-set), so repeating the batch that was
in flight at a crash is harmless; counters are persisted together with the
cursor, so they never double count it.
"""

import logging
from collections.abc import Callable
from typing import Final

from redis.asyncio import Redis
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.context import correlation_scope
from app.models.enums import ReplayJobKind, ReplayJobStatus
from app.observability.metrics import REPLAY_JOBS, REPLAY_JOBS_RUNNING
from app.observability.tracing import context_from_traceparent, start_span
from app.repositories.live_location import LiveLocationRepository, LiveLocationStoreError
from app.repositories.projection import ProjectionError, ProjectionStateError
from app.repositories.replay_job import LeaseLostError, ReplayJobRepository
from app.schemas.replay_job import ReplayJobRead
from app.services.projection_rebuild import RebuildError, RebuildExecutor, RebuildSettings
from app.services.replay import ReplayCursor, ReplayOptions, ReplayStats, replay
from app.services.replay_context import JobCancelled, JobContext, StopRequested

logger = logging.getLogger(__name__)

ATTEMPTS_EXHAUSTED: Final = "attempts_exhausted"


class ReplayJobRunner:
    """Executes replay jobs claimed from PostgreSQL."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        client: Redis,
        prefix: str,
        worker_id: str,
        lease_seconds: int,
        max_attempts: int,
        retry_backoff_seconds: float,
        rebuild_settings: RebuildSettings,
        should_stop: Callable[[], bool] = lambda: False,
    ) -> None:
        self._session_factory = session_factory
        self._client = client
        self._prefix = prefix
        self._worker_id = worker_id
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._retry_backoff_seconds = retry_backoff_seconds
        self._rebuild_settings = rebuild_settings
        self._should_stop = should_stop

    @property
    def worker_id(self) -> str:
        return self._worker_id

    async def run_next(self) -> bool:
        """Claim and run at most one job; return whether a job was claimed."""
        claim = await self._claim()
        if claim is None:
            return False
        job, trace_parent = claim
        # The span continues the trace of the API request that created the
        # job (its traceparent is stored with the job), across the hand-off
        # through PostgreSQL.
        with (
            correlation_scope(job.id.hex),
            start_span(
                f"replay_job {job.kind.value}",
                context=context_from_traceparent(trace_parent),
                attributes={
                    "fleetpulse.replay_job.id": str(job.id),
                    "fleetpulse.replay_job.kind": job.kind.value,
                    "fleetpulse.replay_job.attempt": job.attempts,
                },
            ),
        ):
            await self._execute(job)
        return True

    async def _claim(self) -> tuple[ReplayJobRead, str | None] | None:
        async with self._session_factory() as session:
            repository = ReplayJobRepository(session)
            claimed = await repository.claim_next(self._worker_id, self._lease_seconds)
            if claimed is None:
                await session.rollback()
                return None
            await session.commit()
            await session.refresh(claimed)
            return ReplayJobRead.from_job(claimed), claimed.trace_parent

    async def _execute(self, job: ReplayJobRead) -> None:
        logger.info(
            "Replay job %s claimed by %s: kind=%s attempt=%d resume_scanned=%d",
            job.id,
            self._worker_id,
            job.kind.value,
            job.attempts,
            job.progress.events_scanned,
        )
        ctx = JobContext(
            job_id=job.id,
            worker_id=self._worker_id,
            attempt=job.attempts,
            lease_seconds=self._lease_seconds,
            session_factory=self._session_factory,
            should_stop=self._should_stop,
        )
        rebuild: RebuildExecutor | None = None
        stats = ReplayStats()
        REPLAY_JOBS_RUNNING.labels(job.kind.value).inc()
        try:
            if job.kind is ReplayJobKind.REBUILD:
                # Built before the cancel/attempts checks: a job taken over from a
                # crashed worker may already own a registered shadow namespace, and
                # finishing the job without discarding it would leave live writes
                # dual-writing into an abandoned projection forever.
                rebuild = RebuildExecutor(
                    ctx=ctx,
                    session_factory=self._session_factory,
                    client=self._client,
                    prefix=self._prefix,
                    settings=self._rebuild_settings,
                )
                rebuild.adopt(job)
            if job.cancel_requested:
                raise JobCancelled
            if job.attempts > self._max_attempts:
                raise RebuildError(ATTEMPTS_EXHAUSTED, "the job exceeded its retry budget")
            if rebuild is not None:
                stats = await rebuild.run(job)
            else:
                stats = await self._run_incremental(job, ctx)
        except LeaseLostError:
            logger.warning("Replay job %s lost its lease; another worker owns it now", job.id)
        except JobCancelled:
            await self._abort(rebuild, ctx)
            await self._finish(job, ctx, ReplayJobStatus.CANCELLED, None, "cancelled by request")
        except StopRequested:
            await self._requeue(job, 0.0, None, "worker shutting down")
        except (
            LiveLocationStoreError,
            ProjectionError,
            SQLAlchemyError,
            OSError,
            TimeoutError,
        ) as exc:
            if isinstance(exc, ProjectionStateError):
                await self._fail(job, ctx, rebuild, "projection_state", exc)
            else:
                await self._retry_or_fail(job, ctx, rebuild, exc)
        except RebuildError as exc:
            await self._fail(job, ctx, rebuild, exc.code, exc)
        except Exception as exc:
            logger.error(
                "Replay job %s failed unexpectedly (%s)", job.id, type(exc).__name__, exc_info=False
            )
            await self._fail(job, ctx, rebuild, "internal_error", exc)
        else:
            warning_code = "events_rejected" if stats.rejected else None
            warning = (
                f"{stats.rejected} event(s) cannot be stored in the Redis GEO index"
                if stats.rejected
                else None
            )
            await self._finish(job, ctx, ReplayJobStatus.COMPLETED, warning_code, warning)
            logger.info("Replay job %s completed: %s", job.id, stats.summary())
        finally:
            REPLAY_JOBS_RUNNING.labels(job.kind.value).dec()

    async def _run_incremental(self, job: ReplayJobRead, ctx: JobContext) -> ReplayStats:
        progress = job.progress
        stats = ReplayStats(
            batches=progress.batches_done,
            scanned=progress.events_scanned,
            applied=progress.events_applied,
            unchanged=progress.events_unchanged,
            stale=progress.events_stale,
            rejected=progress.events_rejected,
        )
        cursor = (
            ReplayCursor(progress.cursor.recorded_at, progress.cursor.event_id)
            if progress.cursor is not None
            else ReplayCursor()
        )
        options = ReplayOptions(
            vehicle_id=job.vehicle_id,
            shipment_id=job.shipment_id,
            start=job.window_start,
            end=job.window_end,
            batch_size=job.batch_size,
            max_events=job.max_events,
        )
        # A following repository: it writes through the routing script, so an
        # incremental replay also reaches a shadow that a rebuild registered.
        target = LiveLocationRepository(self._client, prefix=self._prefix)

        async def on_batch(batch_cursor: ReplayCursor, batch_stats: ReplayStats) -> None:
            await ctx.save_progress(batch_cursor, batch_stats)

        await replay(
            self._session_factory,
            target,
            options,
            stats,
            run_id=job.id.hex[:8],
            cursor=cursor,
            on_batch=on_batch,
        )
        return stats

    async def _abort(self, rebuild: RebuildExecutor | None, ctx: JobContext) -> None:
        if rebuild is None:
            return
        # Only the current owner may tear the shadow down; a worker that lost its
        # lease (or cannot tell) leaves it to its successor / the next rebuild.
        if await ctx.still_owner() is not True:
            logger.warning(
                "Replay job %s: not discarding the shadow projection (job ownership not confirmed)",
                ctx.job_id,
            )
            return
        try:
            await rebuild.abort()
        except (ProjectionError, OSError, TimeoutError) as exc:
            logger.warning(
                "Shadow cleanup failed (%s); it will be reclaimed later", type(exc).__name__
            )

    async def _finish(
        self,
        job: ReplayJobRead,
        ctx: JobContext,
        status: ReplayJobStatus,
        code: str | None,
        message: str | None,
    ) -> None:
        try:
            async with self._session_factory() as session:
                await ReplayJobRepository(session).finish(
                    job.id,
                    ctx.worker_id,
                    ctx.attempt,
                    status,
                    error_code=code,
                    error_message=message,
                )
                await session.commit()
        except LeaseLostError:
            logger.warning("Replay job %s could not be finished: lease lost", job.id)
            return
        REPLAY_JOBS.labels(job.kind.value, status.value).inc()

    async def _fail(
        self,
        job: ReplayJobRead,
        ctx: JobContext,
        rebuild: RebuildExecutor | None,
        code: str,
        exc: Exception,
    ) -> None:
        # Messages are our own (never connection strings); the type is logged
        # as well so operators can tell a bug from a data problem.
        logger.error("Replay job %s failed: %s (%s)", job.id, code, type(exc).__name__)
        await self._abort(rebuild, ctx)
        await self._finish(job, ctx, ReplayJobStatus.FAILED, code, _safe_message(code, exc))

    async def _retry_or_fail(
        self,
        job: ReplayJobRead,
        ctx: JobContext,
        rebuild: RebuildExecutor | None,
        exc: Exception,
    ) -> None:
        code = _transient_code(exc)
        if job.attempts >= self._max_attempts:
            await self._fail(job, ctx, rebuild, code, exc)
            return
        delay = self._retry_backoff_seconds * job.attempts
        logger.warning(
            "Replay job %s hit a transient failure (%s); retry %d/%d in %.1fs",
            job.id,
            code,
            job.attempts,
            self._max_attempts,
            delay,
        )
        await self._requeue(job, delay, code, f"transient failure: {code}")

    async def _requeue(
        self, job: ReplayJobRead, delay: float, code: str | None, message: str | None
    ) -> None:
        try:
            async with self._session_factory() as session:
                await ReplayJobRepository(session).requeue(
                    job.id,
                    self._worker_id,
                    job.attempts,
                    delay_seconds=delay,
                    error_code=code,
                    error_message=message,
                )
                await session.commit()
        except LeaseLostError:
            logger.warning("Replay job %s could not be re-queued: lease lost", job.id)
            return
        REPLAY_JOBS.labels(job.kind.value, ReplayJobStatus.QUEUED.value).inc()


def _transient_code(exc: Exception) -> str:
    if isinstance(exc, LiveLocationStoreError | ProjectionError):
        return "redis_unavailable"
    if isinstance(exc, SQLAlchemyError):
        return "database_error"
    return "io_error"


def _safe_message(code: str, exc: Exception) -> str:
    """A client-visible failure description that never echoes driver text."""
    if isinstance(exc, RebuildError):
        return str(exc)
    return f"{code}: {type(exc).__name__}"
