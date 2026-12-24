"""Per-data-set retention rules: what is old, what is protected, how it goes.

Every policy follows the same bounded protocol, executed by the runner inside
one short transaction per batch:

1. scan at most ``batch_size`` *candidate* rows older than the frozen cutoff, in
   an indexed keyset order ``(timestamp, id)`` strictly after the persisted
   cursor;
2. evaluate the policy's *eligibility* predicate (protections) per row - rows
   that fail it are counted as ``protected`` and skipped, and the cursor moves
   past them, so they are never rescanned within the run;
3. unless this is a dry run, lock the eligible rows (``FOR UPDATE``), re-check
   eligibility on the locked versions and delete (or archive-then-delete) only
   those. The re-check matters for rows that can change state concurrently, for
   example a DLQ message for which a replay was requested a moment ago.

Nothing here commits. The runner commits the batch together with the policy's
cursor and counters, so progress and deletions are atomic: after a crash the
run resumes exactly after the last committed batch, and totals stay exact.

Protections (see README, "Data lifecycle and retention"):

- ``gps_telemetry``: only rows whose *both* ``recorded_at`` and ``received_at``
  are older than the cutoff (a late-arriving event with an old device clock is
  kept until it has been in the database for the full period); the newest row
  of each vehicle is kept (``RETENTION_GPS_TELEMETRY_KEEP_LATEST_PER_VEHICLE``)
  so a projection rebuild and the inactivity monitor still know every vehicle's
  last position; rows whose ``event_id`` has an active DLQ replay are kept
  (its downstream verifier looks for them); and the whole policy *defers* while
  a queued/running replay job may read telemetry older than the cutoff.
- ``alerts``: resolved alerts only, by ``resolved_at``; their transitions go
  with them (counted as ``cascaded``). Open/acknowledged alerts are never
  touched.
- ``audit_events``: by ``occurred_at``.
- ``dlq_messages``: only ``replayed``/``discarded`` messages, with no active
  replay, whose last activity is older than the cutoff. Unresolved quarantines
  (``registered``/``replay_failed``) are never deleted. Their replay history
  goes with them (``cascaded``). Inline payload bytes are purged earlier, and
  separately, by the DLQ replay worker (``DLQ_PAYLOAD_RETENTION_DAYS``).
- ``replay_jobs`` / ``retention_runs``: terminal rows only, by finish time; the
  run that is executing never deletes itself.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy import (
    ColumnElement,
    and_,
    delete,
    exists,
    func,
    literal,
    or_,
    select,
    true,
    tuple_,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute, aliased

from app.models.alert import Alert, AlertTransition
from app.models.dlq import DlqMessage, DlqReplay
from app.models.enums import (
    AlertStatus,
    DeliveryStatus,
    DlqMessageStatus,
    DlqReplayStatus,
    ReplayJobStatus,
    RetentionPolicyName,
    RetentionRunStatus,
)
from app.models.gps_telemetry import GpsTelemetry
from app.models.notification import Notification, NotificationDelivery
from app.models.replay_job import ReplayJob
from app.models.retention import GpsTelemetryArchive, RetentionRun, RetentionRunPolicy
from app.models.user import AuditEvent
from app.repositories.retention import TELEMETRY_RETENTION_LOCK
from app.services.event_time import configured_policy

_ACTIVE_DLQ_REPLAY = (
    DlqReplayStatus.REQUESTED,
    DlqReplayStatus.PUBLISHING,
    DlqReplayStatus.PROCESSING,
)
_TERMINAL_DLQ_MESSAGE = (DlqMessageStatus.REPLAYED, DlqMessageStatus.DISCARDED)
_TERMINAL_JOB = (ReplayJobStatus.COMPLETED, ReplayJobStatus.FAILED, ReplayJobStatus.CANCELLED)
_TERMINAL_RUN = (
    RetentionRunStatus.SUCCEEDED,
    RetentionRunStatus.FAILED,
    RetentionRunStatus.CANCELLED,
)
_ACTIVE_JOB = (ReplayJobStatus.QUEUED, ReplayJobStatus.RUNNING)


@dataclass(frozen=True, slots=True)
class PolicyContext:
    """Everything one batch needs; immutable for the batch."""

    run_id: UUID
    cutoff: datetime
    cursor: tuple[datetime, UUID] | None
    batch_size: int
    dry_run: bool
    action: str = "delete"
    keep_latest_per_vehicle: bool = True


@dataclass(frozen=True, slots=True)
class BatchResult:
    scanned: int
    eligible: int
    deleted: int = 0
    archived: int = 0
    cascaded: int = 0
    #: Key of the last scanned row; ``None`` when nothing was scanned.
    cursor: tuple[datetime, UUID] | None = None
    #: Fewer rows than the batch size were scanned: the policy is done.
    exhausted: bool = False
    #: Set when the policy must not run now (nothing was scanned or changed).
    deferred_reason: str | None = None

    @property
    def protected(self) -> int:
        return self.scanned - self.eligible


@dataclass(frozen=True, slots=True)
class PreviewResult:
    eligible: int
    capped: bool
    oldest: datetime | None
    deferred_reason: str | None = None


class RetentionPolicyExecutor(Protocol):
    name: RetentionPolicyName

    async def run_batch(self, session: AsyncSession, ctx: PolicyContext) -> BatchResult: ...

    async def preview(
        self, session: AsyncSession, ctx: PolicyContext, *, cap: int
    ) -> PreviewResult: ...


# ----------------------------------------------------------------------
# Shared keyset machinery
# ----------------------------------------------------------------------
class _KeysetPolicy:
    """Common scan/preview logic; subclasses supply columns and predicates."""

    name: RetentionPolicyName
    timestamp_column: InstrumentedAttribute[Any]
    id_column: InstrumentedAttribute[Any]

    def candidate_filter(self, ctx: PolicyContext) -> ColumnElement[bool]:
        """Rows old enough to be *considered* (uses the keyset index)."""
        candidate: ColumnElement[bool] = type(self).timestamp_column < ctx.cutoff
        return candidate

    def eligible_filter(self, ctx: PolicyContext) -> ColumnElement[bool]:
        """Protections; rows failing it are kept and counted as protected."""
        return true()

    async def deferred_reason(self, session: AsyncSession, ctx: PolicyContext) -> str | None:
        return None

    async def delete_eligible(
        self, session: AsyncSession, ctx: PolicyContext, ids: Sequence[UUID]
    ) -> tuple[int, int, int]:
        """Delete the locked, re-checked rows; return ``(deleted, archived, cascaded)``."""
        raise NotImplementedError

    def _keyset(self, ctx: PolicyContext) -> ColumnElement[bool]:
        if ctx.cursor is None:
            return true()
        cursor_at, cursor_id = ctx.cursor
        return tuple_(type(self).timestamp_column, type(self).id_column) > tuple_(
            literal(cursor_at), literal(cursor_id)
        )

    async def _lock_eligible(
        self, session: AsyncSession, ctx: PolicyContext, ids: Sequence[UUID]
    ) -> list[UUID]:
        """Lock the candidate rows and return those still eligible."""
        rows = await session.execute(
            select(type(self).id_column)
            .where(
                type(self).id_column.in_(ids),
                self.candidate_filter(ctx),
                self.eligible_filter(ctx),
            )
            .order_by(type(self).id_column)
            .with_for_update()
        )
        return [row[0] for row in rows.all()]

    async def run_batch(self, session: AsyncSession, ctx: PolicyContext) -> BatchResult:
        reason = await self.deferred_reason(session, ctx)
        if reason is not None:
            return BatchResult(scanned=0, eligible=0, deferred_reason=reason, exhausted=True)
        rows = (
            await session.execute(
                select(
                    type(self).id_column,
                    type(self).timestamp_column,
                    self.eligible_filter(ctx).label("eligible"),
                )
                .where(self.candidate_filter(ctx), self._keyset(ctx))
                .order_by(type(self).timestamp_column, type(self).id_column)
                .limit(ctx.batch_size)
            )
        ).all()
        if not rows:
            return BatchResult(scanned=0, eligible=0, exhausted=True)
        eligible_ids = [row[0] for row in rows if row[2]]
        deleted = archived = cascaded = 0
        if eligible_ids and not ctx.dry_run:
            deleted, archived, cascaded = await self.delete_eligible(session, ctx, eligible_ids)
        last = rows[-1]
        return BatchResult(
            scanned=len(rows),
            eligible=len(eligible_ids),
            deleted=deleted,
            archived=archived,
            cascaded=cascaded,
            cursor=(last[1], last[0]),
            exhausted=len(rows) < ctx.batch_size,
        )

    async def preview(
        self, session: AsyncSession, ctx: PolicyContext, *, cap: int
    ) -> PreviewResult:
        """Bounded count of currently eligible rows (never a full-table count)."""
        reason = await self.deferred_reason(session, ctx)
        limited = (
            select(literal(1))
            .where(self.candidate_filter(ctx), self.eligible_filter(ctx))
            .limit(cap + 1)
            .subquery()
        )
        count = int(await session.scalar(select(func.count()).select_from(limited)) or 0)
        oldest = await session.scalar(
            select(type(self).timestamp_column)
            .where(self.candidate_filter(ctx))
            .order_by(type(self).timestamp_column)
            .limit(1)
        )
        return PreviewResult(
            eligible=min(count, cap),
            capped=count > cap,
            oldest=oldest,
            deferred_reason=reason,
        )


# ----------------------------------------------------------------------
# Policies
# ----------------------------------------------------------------------
class GpsTelemetryPolicy(_KeysetPolicy):
    name = RetentionPolicyName.GPS_TELEMETRY
    timestamp_column = GpsTelemetry.recorded_at
    id_column = GpsTelemetry.event_id

    def eligible_filter(self, ctx: PolicyContext) -> ColumnElement[bool]:
        newer = aliased(GpsTelemetry, name="newer")
        conditions: list[ColumnElement[bool]] = [
            # Recently *received* history stays, whatever the device clock says.
            GpsTelemetry.received_at < ctx.cutoff,
            # An active DLQ replay of this event is being verified against it.
            ~exists(
                select(literal(1))
                .select_from(DlqMessage)
                .join(DlqReplay, DlqReplay.message_id == DlqMessage.id)
                .where(
                    DlqMessage.event_id == GpsTelemetry.event_id,
                    DlqReplay.status.in_(_ACTIVE_DLQ_REPLAY),
                )
            ),
        ]
        if ctx.keep_latest_per_vehicle:
            # Deletable only if the same vehicle has a newer *valid* row, so the
            # newest valid row of every vehicle always survives. A future-dated
            # legacy row (see app.services.event_time) is not "newer": it must
            # not make the real latest observation deletable. Such rows are
            # themselves kept until remediation quarantines them.
            skew = timedelta(seconds=configured_policy().max_future_skew_seconds)
            conditions.append(
                exists(
                    select(literal(1)).where(
                        newer.vehicle_id == GpsTelemetry.vehicle_id,
                        tuple_(newer.recorded_at, newer.event_id)
                        > tuple_(GpsTelemetry.recorded_at, GpsTelemetry.event_id),
                        newer.recorded_at <= newer.received_at + skew,
                    )
                )
            )
        return and_(*conditions)

    async def deferred_reason(self, session: AsyncSession, ctx: PolicyContext) -> str | None:
        if not ctx.dry_run:
            # Exclusive against replay-job / DLQ-replay creation (which hold it
            # shared): see app.repositories.retention.
            await session.execute(select(func.pg_advisory_xact_lock(TELEMETRY_RETENTION_LOCK)))
        job_id = await session.scalar(
            select(ReplayJob.id)
            .where(
                ReplayJob.status.in_(_ACTIVE_JOB),
                or_(ReplayJob.window_start.is_(None), ReplayJob.window_start < ctx.cutoff),
            )
            .order_by(ReplayJob.created_at)
            .limit(1)
        )
        if job_id is None:
            return None
        return (
            f"replay job {job_id} is queued or running and may read telemetry older than "
            "the cutoff; telemetry retention resumes after it finishes"
        )

    async def delete_eligible(
        self, session: AsyncSession, ctx: PolicyContext, ids: Sequence[UUID]
    ) -> tuple[int, int, int]:
        doomed = await self._lock_eligible(session, ctx, ids)
        if not doomed:
            return 0, 0, 0
        archived = 0
        if ctx.action == "archive":
            columns = (
                "event_id",
                "vehicle_id",
                "shipment_id",
                "latitude",
                "longitude",
                "speed_kmh",
                "heading",
                "recorded_at",
                "received_at",
                "schema_version",
            )
            source = select(*(getattr(GpsTelemetry, column) for column in columns)).where(
                GpsTelemetry.event_id.in_(doomed)
            )
            inserted = await session.execute(
                pg_insert(GpsTelemetryArchive)
                .from_select(list(columns), source)
                .on_conflict_do_nothing(index_elements=[GpsTelemetryArchive.event_id])
                .returning(GpsTelemetryArchive.event_id)
            )
            archived = len(inserted.all())
        result = await session.execute(
            delete(GpsTelemetry)
            .where(GpsTelemetry.event_id.in_(doomed))
            .returning(GpsTelemetry.event_id)
            .execution_options(synchronize_session=False)
        )
        return len(result.all()), archived, 0


class AlertsPolicy(_KeysetPolicy):
    name = RetentionPolicyName.ALERTS
    timestamp_column = Alert.resolved_at
    id_column = Alert.id

    def candidate_filter(self, ctx: PolicyContext) -> ColumnElement[bool]:
        return and_(Alert.status == AlertStatus.RESOLVED, Alert.resolved_at < ctx.cutoff)

    async def delete_eligible(
        self, session: AsyncSession, ctx: PolicyContext, ids: Sequence[UUID]
    ) -> tuple[int, int, int]:
        doomed = await self._lock_eligible(session, ctx, ids)
        if not doomed:
            return 0, 0, 0
        transitions = await session.execute(
            delete(AlertTransition)
            .where(AlertTransition.alert_id.in_(doomed))
            .returning(AlertTransition.id)
            .execution_options(synchronize_session=False)
        )
        cascaded = len(transitions.all())
        result = await session.execute(
            delete(Alert)
            .where(Alert.id.in_(doomed))
            .returning(Alert.id)
            .execution_options(synchronize_session=False)
        )
        return len(result.all()), 0, cascaded


class AuditEventsPolicy(_KeysetPolicy):
    name = RetentionPolicyName.AUDIT_EVENTS
    timestamp_column = AuditEvent.occurred_at
    id_column = AuditEvent.id

    async def delete_eligible(
        self, session: AsyncSession, ctx: PolicyContext, ids: Sequence[UUID]
    ) -> tuple[int, int, int]:
        result = await session.execute(
            delete(AuditEvent)
            .where(AuditEvent.id.in_(ids), AuditEvent.occurred_at < ctx.cutoff)
            .returning(AuditEvent.id)
            .execution_options(synchronize_session=False)
        )
        return len(result.all()), 0, 0


class DlqMessagesPolicy(_KeysetPolicy):
    name = RetentionPolicyName.DLQ_MESSAGES
    timestamp_column = DlqMessage.quarantined_at
    id_column = DlqMessage.id

    def eligible_filter(self, ctx: PolicyContext) -> ColumnElement[bool]:
        return and_(
            DlqMessage.status.in_(_TERMINAL_DLQ_MESSAGE),
            DlqMessage.updated_at < ctx.cutoff,
            DlqMessage.last_failure_at < ctx.cutoff,
            ~exists(
                select(literal(1)).where(
                    DlqReplay.message_id == DlqMessage.id,
                    DlqReplay.status.in_(_ACTIVE_DLQ_REPLAY),
                )
            ),
        )

    async def delete_eligible(
        self, session: AsyncSession, ctx: PolicyContext, ids: Sequence[UUID]
    ) -> tuple[int, int, int]:
        doomed = await self._lock_eligible(session, ctx, ids)
        if not doomed:
            return 0, 0, 0
        replays = await session.execute(
            delete(DlqReplay)
            .where(DlqReplay.message_id.in_(doomed))
            .returning(DlqReplay.id)
            .execution_options(synchronize_session=False)
        )
        cascaded = len(replays.all())
        result = await session.execute(
            delete(DlqMessage)
            .where(DlqMessage.id.in_(doomed))
            .returning(DlqMessage.id)
            .execution_options(synchronize_session=False)
        )
        return len(result.all()), 0, cascaded


class ReplayJobsPolicy(_KeysetPolicy):
    name = RetentionPolicyName.REPLAY_JOBS
    timestamp_column = ReplayJob.created_at
    id_column = ReplayJob.id

    def eligible_filter(self, ctx: PolicyContext) -> ColumnElement[bool]:
        return and_(
            ReplayJob.status.in_(_TERMINAL_JOB),
            func.coalesce(ReplayJob.finished_at, ReplayJob.updated_at) < ctx.cutoff,
        )

    async def delete_eligible(
        self, session: AsyncSession, ctx: PolicyContext, ids: Sequence[UUID]
    ) -> tuple[int, int, int]:
        doomed = await self._lock_eligible(session, ctx, ids)
        if not doomed:
            return 0, 0, 0
        result = await session.execute(
            delete(ReplayJob)
            .where(ReplayJob.id.in_(doomed))
            .returning(ReplayJob.id)
            .execution_options(synchronize_session=False)
        )
        return len(result.all()), 0, 0


class RetentionRunsPolicy(_KeysetPolicy):
    name = RetentionPolicyName.RETENTION_RUNS
    timestamp_column = RetentionRun.created_at
    id_column = RetentionRun.id

    def eligible_filter(self, ctx: PolicyContext) -> ColumnElement[bool]:
        return and_(
            RetentionRun.status.in_(_TERMINAL_RUN),
            func.coalesce(RetentionRun.finished_at, RetentionRun.updated_at) < ctx.cutoff,
            RetentionRun.id != ctx.run_id,
        )

    async def delete_eligible(
        self, session: AsyncSession, ctx: PolicyContext, ids: Sequence[UUID]
    ) -> tuple[int, int, int]:
        doomed = await self._lock_eligible(session, ctx, ids)
        if not doomed:
            return 0, 0, 0
        policies = await session.execute(
            delete(RetentionRunPolicy)
            .where(RetentionRunPolicy.run_id.in_(doomed))
            .returning(RetentionRunPolicy.run_id)
            .execution_options(synchronize_session=False)
        )
        cascaded = len(policies.all())
        result = await session.execute(
            delete(RetentionRun)
            .where(RetentionRun.id.in_(doomed))
            .returning(RetentionRun.id)
            .execution_options(synchronize_session=False)
        )
        return len(result.all()), 0, cascaded


class NotificationsPolicy(_KeysetPolicy):
    name = RetentionPolicyName.NOTIFICATIONS
    timestamp_column = Notification.created_at
    id_column = Notification.id

    def eligible_filter(self, ctx: PolicyContext) -> ColumnElement[bool]:
        return ~exists(
            select(literal(1)).where(
                NotificationDelivery.notification_id == Notification.id,
                NotificationDelivery.status.in_((DeliveryStatus.PENDING, DeliveryStatus.SENDING)),
            )
        )

    async def delete_eligible(
        self, session: AsyncSession, ctx: PolicyContext, ids: Sequence[UUID]
    ) -> tuple[int, int, int]:
        doomed = await self._lock_eligible(session, ctx, ids)
        if not doomed:
            return 0, 0, 0
        deliveries = await session.execute(
            delete(NotificationDelivery)
            .where(NotificationDelivery.notification_id.in_(doomed))
            .returning(NotificationDelivery.id)
            .execution_options(synchronize_session=False)
        )
        cascaded = len(deliveries.all())
        result = await session.execute(
            delete(Notification)
            .where(Notification.id.in_(doomed))
            .returning(Notification.id)
            .execution_options(synchronize_session=False)
        )
        return len(result.all()), 0, cascaded


EXECUTORS: dict[RetentionPolicyName, RetentionPolicyExecutor] = {
    executor.name: executor
    for executor in (
        GpsTelemetryPolicy(),
        AlertsPolicy(),
        AuditEventsPolicy(),
        DlqMessagesPolicy(),
        ReplayJobsPolicy(),
        RetentionRunsPolicy(),
        NotificationsPolicy(),
    )
}

#: Execution order (telemetry first: it is the largest and the most valuable).
POLICY_ORDER: tuple[RetentionPolicyName, ...] = tuple(RetentionPolicyName)

__all__ = [
    "EXECUTORS",
    "POLICY_ORDER",
    "BatchResult",
    "PolicyContext",
    "PreviewResult",
    "RetentionPolicyExecutor",
]
