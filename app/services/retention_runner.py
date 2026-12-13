"""Execute retention runs: one bounded, fenced transaction per batch.

Per batch the runner opens a transaction that

1. sets ``lock_timeout``/``statement_timeout`` locally, so retention can never
   hold locks behind a slow statement for long or wait forever on ingestion;
2. renews the lease *and locks the run row* (:meth:`RetentionRepository.heartbeat`):
   a worker that lost its lease fails here, before deleting anything;
3. scans and (unless dry) deletes at most ``RETENTION_BATCH_SIZE`` rows;
4. writes the policy's new cursor and counters;
5. commits all of it at once.

Crash recovery: an expired lease lets any worker claim the run again
(``attempts`` + 1); it continues every unfinished policy from its persisted
cursor with its *frozen* cutoff. Nothing is counted twice and nothing outside
the original boundary is ever touched. Graceful shutdown (``SIGTERM``) finishes
the in-flight batch and hands the run back as ``queued``.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from sqlalchemy import func, text
from sqlalchemy.exc import DBAPIError, IntegrityError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.context import correlation_scope
from app.models.enums import (
    RetentionPolicyName,
    RetentionPolicyStatus,
    RetentionRunStatus,
    RetentionTrigger,
)
from app.observability.metrics import (
    RETENTION_BATCH_DURATION,
    RETENTION_ENABLED,
    RETENTION_FAILURES,
    RETENTION_LAST_SUCCESS,
    RETENTION_POLICY_RESULTS,
    RETENTION_RECORDS,
    RETENTION_RUNS,
)
from app.observability.tracing import context_from_traceparent, start_span
from app.repositories.retention import RetentionLeaseLostError, RetentionRepository
from app.services.audit import AuditAction, AuditService
from app.services.retention import build_run, enabled_policies, policy_days
from app.services.retention_policies import EXECUTORS, BatchResult, PolicyContext
from app.services.transactions import commit_session

logger = logging.getLogger(__name__)

#: Bounds for one batch transaction (``SET LOCAL``; reset at commit/rollback).
LOCK_TIMEOUT = "5s"
STATEMENT_TIMEOUT = "120s"
#: Attempts of one batch after a transient database error before the policy fails.
BATCH_ATTEMPTS = 3


class _PolicyOutcome(StrEnum):
    DONE = "done"
    FAILED = "failed"
    CANCELLED = "cancelled"
    STOPPED = "stopped"
    LEASE_LOST = "lease_lost"


@dataclass(frozen=True, slots=True)
class _Claim:
    run_id: UUID
    attempt: int
    max_attempts: int
    dry_run: bool
    cancel_requested: bool
    trace_parent: str | None
    correlation_id: str | None
    policies: tuple[RetentionPolicyName, ...]


class RetentionRunner:
    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        worker_id: str,
        should_stop: Callable[[], bool],
        sleep: Callable[[float], object] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings
        self._worker_id = worker_id
        self._should_stop = should_stop
        self._sleep = sleep

    # ------------------------------------------------------------------
    # Scheduling and metrics
    # ------------------------------------------------------------------
    async def schedule_if_due(self) -> UUID | None:
        """Queue a scheduled real run when retention is enabled and one is due."""
        if not self._settings.retention_enabled:
            return None
        policies = enabled_policies(self._settings)
        if not policies:
            return None
        async with self._session_factory() as session:
            repo = RetentionRepository(session)
            if not await repo.scheduled_run_due(self._settings.retention_interval_seconds):
                await session.rollback()
                return None
            run = build_run(
                self._settings,
                trigger=RetentionTrigger.SCHEDULED,
                dry_run=False,
                policies=policies,
                reason="scheduled",
            )
            repo.add_run(run)
            try:
                await session.commit()
            except IntegrityError:
                # Another worker (or an operator) queued a run meanwhile.
                await session.rollback()
                return None
            logger.info("Scheduled retention run %s (%d policies)", run.id, len(policies))
            return run.id

    async def publish_metrics(self) -> None:
        """Refresh the enabled/last-success gauges from durable rows."""
        async with self._session_factory() as session:
            last = await RetentionRepository(session).last_completed_policies()
        for policy in RetentionPolicyName:
            enabled = self._settings.retention_enabled and policy_days(self._settings, policy) > 0
            RETENTION_ENABLED.labels(policy.value).set(1 if enabled else 0)
            finished = last.get(policy)
            RETENTION_LAST_SUCCESS.labels(policy.value).set(
                finished.timestamp() if finished is not None else 0
            )

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------
    async def run_next(self) -> bool:
        """Claim and execute one run; ``False`` when nothing is runnable."""
        claim = await self._claim()
        if claim is None:
            return False
        with (
            correlation_scope(claim.correlation_id or f"retention-{claim.run_id}"),
            start_span(
                "retention.run",
                context=context_from_traceparent(claim.trace_parent),
                attributes={
                    "fleetpulse.retention.run_id": str(claim.run_id),
                    "fleetpulse.retention.dry_run": claim.dry_run,
                    "fleetpulse.retention.attempt": claim.attempt,
                },
            ) as span,
        ):
            if claim.attempt > claim.max_attempts:
                await self._finish(
                    claim,
                    RetentionRunStatus.FAILED,
                    code="attempts_exhausted",
                    message=f"the run was claimed {claim.attempt - 1} times without finishing",
                )
                return True
            if claim.cancel_requested:
                await self._finish(claim, RetentionRunStatus.CANCELLED)
                return True
            if not claim.dry_run and not self._settings.retention_enabled:
                # Defence in depth: the API refuses this, but a run may have been
                # queued before an operator switched retention off.
                await self._finish(
                    claim,
                    RetentionRunStatus.FAILED,
                    code="retention_disabled",
                    message="RETENTION_ENABLED=false; a real run is not executed",
                )
                return True
            if claim.attempt == 1:
                await self._audit_run(claim, AuditAction.RETENTION_RUN_STARTED, "success")

            failed: list[str] = []
            for policy in claim.policies:
                outcome = await self._run_policy(claim, policy)
                if outcome is _PolicyOutcome.LEASE_LOST:
                    logger.warning(
                        "Lost the lease of retention run %s; another worker continues it",
                        claim.run_id,
                    )
                    span.set_attribute("fleetpulse.retention.outcome", "lease_lost")
                    return True
                if outcome is _PolicyOutcome.STOPPED:
                    await self._requeue(claim)
                    span.set_attribute("fleetpulse.retention.outcome", "requeued")
                    return True
                if outcome is _PolicyOutcome.CANCELLED:
                    await self._finish(claim, RetentionRunStatus.CANCELLED)
                    span.set_attribute("fleetpulse.retention.outcome", "cancelled")
                    return True
                if outcome is _PolicyOutcome.FAILED:
                    failed.append(policy.value)

            if failed:
                await self._finish(
                    claim,
                    RetentionRunStatus.FAILED,
                    code="policy_failed",
                    message="failed policies: " + ", ".join(failed),
                )
                span.set_attribute("fleetpulse.retention.outcome", "failed")
            else:
                await self._finish(claim, RetentionRunStatus.SUCCEEDED)
                span.set_attribute("fleetpulse.retention.outcome", "succeeded")
        return True

    async def _claim(self) -> _Claim | None:
        async with self._session_factory() as session:
            repo = RetentionRepository(session)
            run = await repo.claim_next(self._worker_id, self._settings.retention_lease_seconds)
            if run is None:
                await session.rollback()
                return None
            # Read the id before expire_all(): an expired attribute would load lazily
            # (synchronous IO, which an AsyncSession forbids).
            run_id = run.id
            await commit_session(session)
            # Reload: server-side defaults (now(), attempts + 1) are now final.
            session.expire_all()
            refreshed = await repo.get_run(run_id)
            if refreshed is None:  # pragma: no cover - claimed row cannot vanish
                return None
            pending = tuple(
                row.policy
                for row in refreshed.policies
                if row.status in (RetentionPolicyStatus.PENDING, RetentionPolicyStatus.RUNNING)
            )
            claim = _Claim(
                run_id=refreshed.id,
                attempt=refreshed.attempts,
                max_attempts=refreshed.max_attempts,
                dry_run=refreshed.dry_run,
                cancel_requested=refreshed.cancel_requested,
                trace_parent=refreshed.trace_parent,
                correlation_id=refreshed.correlation_id,
                policies=pending,
            )
        logger.info(
            "Claimed retention run %s (attempt %d, dry_run=%s, policies=%s)",
            claim.run_id,
            claim.attempt,
            claim.dry_run,
            ",".join(policy.value for policy in claim.policies) or "-",
        )
        return claim

    async def _run_policy(self, claim: _Claim, policy: RetentionPolicyName) -> _PolicyOutcome:
        while True:
            if self._should_stop():
                return _PolicyOutcome.STOPPED
            started = time.perf_counter()
            try:
                result, status = await self._batch_with_retry(claim, policy)
            except RetentionLeaseLostError:
                return _PolicyOutcome.LEASE_LOST
            except _CancelledRun:
                RETENTION_POLICY_RESULTS.labels(
                    policy.value, RetentionPolicyStatus.CANCELLED.value
                ).inc()
                return _PolicyOutcome.CANCELLED
            except _PolicyFailed:
                RETENTION_POLICY_RESULTS.labels(
                    policy.value, RetentionPolicyStatus.FAILED.value
                ).inc()
                return _PolicyOutcome.FAILED
            elapsed = time.perf_counter() - started
            RETENTION_BATCH_DURATION.labels(policy.value).observe(elapsed)
            self._count(policy, result, dry_run=claim.dry_run)
            if status is not None:
                RETENTION_POLICY_RESULTS.labels(policy.value, status.value).inc()
                logger.info(
                    "Retention policy %s of run %s finished: %s",
                    policy.value,
                    claim.run_id,
                    status.value,
                )
                return _PolicyOutcome.DONE
            await self._pause()

    async def _batch_with_retry(
        self,
        claim: _Claim,
        policy: RetentionPolicyName,
    ) -> tuple[BatchResult, RetentionPolicyStatus | None]:
        last_error: Exception | None = None
        for attempt in range(1, BATCH_ATTEMPTS + 1):
            try:
                return await self._batch(claim, policy)
            except (RetentionLeaseLostError, _CancelledRun):
                raise
            except DBAPIError as exc:
                # Lock/statement timeouts, deadlocks, serialization failures and
                # dropped connections are worth a bounded retry; the batch was
                # rolled back, so retrying cannot double count.
                last_error = exc
                RETENTION_FAILURES.labels(policy.value, "database").inc()
                logger.warning(
                    "Retention batch for %s failed (%s), attempt %d/%d",
                    policy.value,
                    describe_database_error(exc),
                    attempt,
                    BATCH_ATTEMPTS,
                )
                if attempt < BATCH_ATTEMPTS:
                    await self._sleep_for(float(attempt))
            except SQLAlchemyError as exc:
                last_error = exc
                RETENTION_FAILURES.labels(policy.value, "database").inc()
                break
        assert last_error is not None
        await self._fail_policy(claim, policy, last_error)
        raise _PolicyFailed

    async def _batch(
        self, claim: _Claim, policy: RetentionPolicyName
    ) -> tuple[BatchResult, RetentionPolicyStatus | None]:
        """One fenced transaction; returns the result and the final status if done."""
        async with self._session_factory() as session:
            repo = RetentionRepository(session)
            try:
                await session.execute(text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT}'"))
                await session.execute(text(f"SET LOCAL statement_timeout = '{STATEMENT_TIMEOUT}'"))
                cancel = await repo.heartbeat(
                    claim.run_id,
                    self._worker_id,
                    claim.attempt,
                    lease_seconds=self._settings.retention_lease_seconds,
                )
                if cancel:
                    await repo.cancel_open_policies(claim.run_id)
                    await session.commit()
                    raise _CancelledRun
                row = await repo.get_policy(claim.run_id, policy)
                if row is None:  # pragma: no cover - created with the run
                    raise RuntimeError(f"run {claim.run_id} has no {policy.value} policy")
                cutoff = row.cutoff or await repo.freeze_cutoff(claim.run_id, policy)
                if row.batches >= self._settings.retention_max_batches_per_policy:
                    await self._finalize(
                        repo,
                        claim,
                        policy,
                        RetentionPolicyStatus.TRUNCATED,
                        detail=(
                            "RETENTION_MAX_BATCHES_PER_POLICY reached; the next run continues "
                            "with the remaining rows"
                        ),
                    )
                    await session.commit()
                    return BatchResult(scanned=0, eligible=0), RetentionPolicyStatus.TRUNCATED
                cursor = (
                    (row.cursor_at, row.cursor_id)
                    if row.cursor_at is not None and row.cursor_id is not None
                    else None
                )
                started = time.perf_counter()
                with start_span(
                    f"retention.batch {policy.value}",
                    attributes={
                        "db.system.name": "postgresql",
                        "db.operation.name": "DELETE",
                        "db.collection.name": policy.value,
                        "fleetpulse.retention.dry_run": claim.dry_run,
                    },
                ) as span:
                    result = await EXECUTORS[policy].run_batch(
                        session,
                        PolicyContext(
                            run_id=claim.run_id,
                            cutoff=cutoff,
                            cursor=cursor,
                            batch_size=self._settings.retention_batch_size,
                            dry_run=claim.dry_run,
                            action=row.action,
                            keep_latest_per_vehicle=(
                                self._settings.retention_gps_telemetry_keep_latest_per_vehicle
                            ),
                        ),
                    )
                    span.set_attribute("fleetpulse.retention.scanned", result.scanned)
                    span.set_attribute("fleetpulse.retention.deleted", result.deleted)
                elapsed = time.perf_counter() - started
                values: dict[str, object] = {
                    "scanned": row.scanned + result.scanned,
                    "eligible": row.eligible + result.eligible,
                    "protected": row.protected + result.protected,
                    "deleted": row.deleted + result.deleted,
                    "archived": row.archived + result.archived,
                    "cascaded": row.cascaded + result.cascaded,
                    "batches": row.batches + (1 if result.scanned else 0),
                    "duration_seconds": row.duration_seconds + elapsed,
                }
                if result.cursor is not None:
                    values["cursor_at"], values["cursor_id"] = result.cursor
                await repo.update_policy(claim.run_id, policy, values)
                final: RetentionPolicyStatus | None = None
                if result.deferred_reason is not None:
                    final = RetentionPolicyStatus.DEFERRED
                    await self._finalize(repo, claim, policy, final, detail=result.deferred_reason)
                elif result.exhausted:
                    final = RetentionPolicyStatus.COMPLETED
                    await self._finalize(repo, claim, policy, final, detail=None)
                await session.commit()
                return result, final
            except BaseException:
                await session.rollback()
                raise

    async def _finalize(
        self,
        repo: RetentionRepository,
        claim: _Claim,
        policy: RetentionPolicyName,
        status: RetentionPolicyStatus,
        *,
        detail: str | None,
    ) -> None:
        await repo.update_policy(
            claim.run_id,
            policy,
            {"status": status, "detail": detail, "finished_at": func.now()},
        )

    async def _fail_policy(
        self, claim: _Claim, policy: RetentionPolicyName, error: Exception
    ) -> None:
        code = "database_error"
        name = describe_database_error(error)
        async with self._session_factory() as session:
            repo = RetentionRepository(session)
            await repo.heartbeat(
                claim.run_id,
                self._worker_id,
                claim.attempt,
                lease_seconds=self._settings.retention_lease_seconds,
            )
            await repo.update_policy(
                claim.run_id,
                policy,
                {
                    "status": RetentionPolicyStatus.FAILED,
                    "error_code": code,
                    # Type only: driver messages can embed connection details.
                    "error_message": f"{name} after {BATCH_ATTEMPTS} attempt(s)",
                    "finished_at": func.now(),
                },
            )
            await commit_session(session)
        logger.error(
            "Retention policy %s of run %s failed (%s); continuing with the next policy",
            policy.value,
            claim.run_id,
            name,
        )

    async def _finish(
        self,
        claim: _Claim,
        status: RetentionRunStatus,
        *,
        code: str | None = None,
        message: str | None = None,
    ) -> None:
        try:
            async with self._session_factory() as session:
                repo = RetentionRepository(session)
                if status is RetentionRunStatus.CANCELLED:
                    await repo.cancel_open_policies(claim.run_id)
                await repo.finish(
                    claim.run_id,
                    self._worker_id,
                    claim.attempt,
                    status=status,
                    error_code=code,
                    error_message=message,
                )
                run = await repo.get_run(claim.run_id)
                totals: dict[str, object] = {
                    "scanned": sum(row.scanned for row in run.policies) if run else 0,
                    "deleted": sum(row.deleted for row in run.policies) if run else 0,
                    "archived": sum(row.archived for row in run.policies) if run else 0,
                }
                action = (
                    AuditAction.RETENTION_RUN_COMPLETED
                    if status is RetentionRunStatus.SUCCEEDED
                    else AuditAction.RETENTION_RUN_FAILED
                    if status is RetentionRunStatus.FAILED
                    else AuditAction.RETENTION_RUN_CANCEL
                )
                self._record_audit(
                    session,
                    claim,
                    action,
                    "success" if status is RetentionRunStatus.SUCCEEDED else status.value,
                    {**totals, "error_code": code} if code else totals,
                )
                await commit_session(session)
        except RetentionLeaseLostError:
            logger.warning("Lost the lease while finishing retention run %s", claim.run_id)
            return
        RETENTION_RUNS.labels(status.value, "dry_run" if claim.dry_run else "execute").inc()
        logger.info(
            "Retention run %s finished: %s%s",
            claim.run_id,
            status.value,
            f" ({code})" if code else "",
        )

    async def _requeue(self, claim: _Claim) -> None:
        try:
            async with self._session_factory() as session:
                await RetentionRepository(session).requeue(
                    claim.run_id, self._worker_id, claim.attempt
                )
                await commit_session(session)
            logger.info("Retention run %s handed back for a graceful shutdown", claim.run_id)
        except RetentionLeaseLostError:
            logger.warning("Lost the lease while requeueing retention run %s", claim.run_id)

    async def _audit_run(self, claim: _Claim, action: str, outcome: str) -> None:
        async with self._session_factory() as session:
            self._record_audit(
                session,
                claim,
                action,
                outcome,
                {"policies": [policy.value for policy in claim.policies]},
            )
            await commit_session(session)

    def _record_audit(
        self,
        session: AsyncSession,
        claim: _Claim,
        action: str,
        outcome: str,
        details: dict[str, object],
    ) -> None:
        AuditService(session).record(
            action,
            resource_type="retention_run",
            resource_id=claim.run_id,
            outcome=outcome,
            details={
                "worker": self._worker_id,
                "attempt": claim.attempt,
                "dry_run": claim.dry_run,
                **details,
            },
            actor_label=f"worker:{self._worker_id}",
        )

    def _count(self, policy: RetentionPolicyName, result: BatchResult, *, dry_run: bool) -> None:
        name = policy.value
        RETENTION_RECORDS.labels(name, "scanned").inc(result.scanned)
        RETENTION_RECORDS.labels(name, "eligible").inc(result.eligible)
        RETENTION_RECORDS.labels(name, "protected").inc(result.protected)
        if not dry_run:
            RETENTION_RECORDS.labels(name, "deleted").inc(result.deleted)
            RETENTION_RECORDS.labels(name, "archived").inc(result.archived)
            RETENTION_RECORDS.labels(name, "cascaded").inc(result.cascaded)

    async def _pause(self) -> None:
        await self._sleep_for(self._settings.retention_batch_pause_seconds)

    async def _sleep_for(self, seconds: float) -> None:
        if seconds <= 0:
            return
        if self._sleep is not None:
            outcome = self._sleep(seconds)
            if asyncio.iscoroutine(outcome):
                await outcome
            return
        await asyncio.sleep(seconds)


def describe_database_error(error: BaseException) -> str:
    """Driver exception type and SQLSTATE, never the message.

    Driver messages can embed connection details or row values, so only the
    type (unwrapped from SQLAlchemy's and the DBAPI adapter's wrappers) and the
    SQLSTATE are persisted and logged.
    """
    inner: BaseException = error
    if isinstance(error, DBAPIError) and error.orig is not None:
        inner = error.orig
    if inner.__cause__ is not None:
        inner = inner.__cause__
    sqlstate = getattr(inner, "sqlstate", None)
    name = type(inner).__name__
    return f"{name} (SQLSTATE {sqlstate})" if isinstance(sqlstate, str) else name


class _CancelledRun(Exception):
    """An operator asked to cancel the run; raised out of the batch transaction."""


class _PolicyFailed(Exception):
    """A policy failed after its retries; the run continues with the next one."""


__all__ = ["RetentionRunner", "describe_database_error"]
