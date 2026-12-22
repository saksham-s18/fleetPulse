"""Event-time remediation: quarantine legacy future-dated telemetry and repair state.

Telemetry accepted before event-time validation existed may have a device
``recorded_at`` far beyond its server ``received_at``. Such rows froze the Redis
live location, geofence state and route-deviation "has newer" checks. This
service repairs every place they reached:

1. **Telemetry** — rows with ``recorded_at > received_at + skew`` are copied
   unchanged into ``gps_telemetry_quarantine`` and deleted from
   ``gps_telemetry`` *in the same transaction*, one bounded batch at a time
   (``FOR UPDATE SKIP LOCKED``). The copy uses ``ON CONFLICT DO NOTHING`` and
   the delete only removes rows whose quarantine copy exists, so a crash at any
   point loses nothing and a rerun continues where the last one stopped.
2. **Geofence state** — rows whose ``last_recorded_at``, ``pending_since`` or
   ``state_changed_at`` lie beyond ``now + skew`` are healed with the same rule
   the evaluator applies on the next event
   (:func:`app.services.geofence_state.heal_future_snapshot`): zone state and
   valid dwell history are kept, so no duplicate alert is created.
3. **Redis** — every namespace (active, shadow, legacy) is scanned; a poisoned
   entry is replaced with the vehicle's newest valid PostgreSQL row, or removed
   when there is none. The Lua script re-checks atomically that the entry is
   still poisoned, so a concurrent valid write always wins.

A dry run (the default) only reads: PostgreSQL in a ``READ ONLY`` transaction
and Redis with scans. An execution requires explicit confirmation from the
caller, is serialised by an advisory lock, records a
``telemetry_remediation_runs`` row and writes audit events.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import (
    Integer,
    String,
    Uuid,
    and_,
    case,
    delete,
    func,
    literal,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.geofence import GeofenceVehicleState
from app.models.gps_telemetry import GpsTelemetry
from app.models.telemetry_quarantine import GpsTelemetryQuarantine, TelemetryRemediationRun
from app.observability.metrics import TELEMETRY_REMEDIATION
from app.repositories.gps_telemetry import GpsTelemetryRepository
from app.repositories.live_location import PoisonedLocationRepair, RepairOutcome
from app.repositories.projection import ProjectionRepository
from app.services.audit import AuditAction, AuditService
from app.services.event_time import EventTimeViolation, utc_now
from app.services.geofence_state import EPOCH, NIL_EVENT_ID
from app.services.replay import to_live_write

logger = logging.getLogger(__name__)

#: ``pg_advisory_xact_lock`` key serialising remediation executions.
REMEDIATION_LOCK = 0x4650_524D_4544  # "FPRMED"
CONSTRAINT_NAME = "ck_gps_telemetry_recorded_at_not_future"
DEFAULT_BATCH_SIZE = 500
MAX_BATCH_SIZE = 10_000
#: Dry-run counts stop here so a preview never scans an unbounded result.
PREVIEW_CAP = 1_000_000
_ACTOR = "telemetry-remediation"


class RemediationError(Exception):
    """A remediation could not start or finish (message is log-safe)."""


class RemediationLockedError(RemediationError):
    """Another remediation execution holds the lock."""


@dataclass(frozen=True, slots=True)
class RemediationOptions:
    max_future_skew_seconds: int
    batch_size: int = DEFAULT_BATCH_SIZE
    max_batches: int | None = None
    repair_redis: bool = True
    operator: str = "unknown"
    reason: str | None = None

    def __post_init__(self) -> None:
        if not 1 <= self.batch_size <= MAX_BATCH_SIZE:
            raise ValueError(f"batch_size must be between 1 and {MAX_BATCH_SIZE}")
        if self.max_batches is not None and self.max_batches < 1:
            raise ValueError("max_batches must be positive")
        if not self.operator.strip():
            raise ValueError("operator must not be empty")


@dataclass(slots=True)
class RemediationReport:
    """What a dry run found, or what an execution did."""

    dry_run: bool
    max_future_skew_seconds: int
    run_id: str | None = None
    telemetry_poisoned: int = 0
    telemetry_poisoned_capped: bool = False
    telemetry_vehicles: int = 0
    telemetry_over_constraint: int = 0
    telemetry_quarantined: int = 0
    geofence_states_poisoned: int = 0
    geofence_states_repaired: int = 0
    redis_poisoned: dict[str, int] = field(default_factory=dict)
    redis_replaced: int = 0
    redis_removed: int = 0
    redis_skipped: int = 0
    quarantine_rows: int = 0
    constraint_validated: bool | None = None
    complete: bool = False

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


class TelemetryRemediation:
    """Dry-run or execute event-time remediation."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        redis_client: Any | None,
        redis_prefix: str,
        options: RemediationOptions,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._redis = redis_client
        self._prefix = redis_prefix
        self._options = options
        self._clock = clock
        self._skew = timedelta(seconds=options.max_future_skew_seconds)

    # ------------------------------------------------------------------
    # predicates (one definition, used by preview and execution alike)
    # ------------------------------------------------------------------
    def _poisoned_telemetry(self) -> Any:
        return GpsTelemetry.recorded_at > GpsTelemetry.received_at + self._skew

    @staticmethod
    def _poisoned_states(limit: datetime) -> Any:
        return or_(
            GeofenceVehicleState.last_recorded_at > limit,
            GeofenceVehicleState.pending_since > limit,
            GeofenceVehicleState.state_changed_at > limit,
        )

    # ------------------------------------------------------------------
    # dry run
    # ------------------------------------------------------------------
    async def preview(self) -> RemediationReport:
        """Read-only inventory of everything an execution would change."""
        report = RemediationReport(
            dry_run=True, max_future_skew_seconds=self._options.max_future_skew_seconds
        )
        async with self._session_factory() as session:
            await session.execute(text("SET TRANSACTION READ ONLY"))
            await self._count_postgres(session, report)
            await session.rollback()
        if self._options.repair_redis and self._redis is not None:
            await self._count_redis(report)
        # For a dry run, "complete" means there is nothing left to remediate.
        report.complete = (
            report.telemetry_poisoned == 0
            and report.geofence_states_poisoned == 0
            and not any(report.redis_poisoned.values())
        )
        return report

    async def _count_postgres(self, session: AsyncSession, report: RemediationReport) -> None:
        poisoned = select(GpsTelemetry.event_id, GpsTelemetry.vehicle_id).where(
            self._poisoned_telemetry()
        )
        capped = poisoned.limit(PREVIEW_CAP + 1).subquery()
        count = int(await session.scalar(select(func.count()).select_from(capped)) or 0)
        report.telemetry_poisoned = min(count, PREVIEW_CAP)
        report.telemetry_poisoned_capped = count > PREVIEW_CAP
        report.telemetry_vehicles = int(
            await session.scalar(select(func.count(func.distinct(capped.c.vehicle_id)))) or 0
        )
        over = (
            select(GpsTelemetry.event_id)
            .where(GpsTelemetry.recorded_at > GpsTelemetry.received_at + timedelta(hours=1))
            .limit(PREVIEW_CAP)
            .subquery()
        )
        report.telemetry_over_constraint = int(
            await session.scalar(select(func.count()).select_from(over)) or 0
        )
        limit = self._clock() + self._skew
        report.geofence_states_poisoned = int(
            await session.scalar(
                select(func.count())
                .select_from(GeofenceVehicleState)
                .where(self._poisoned_states(limit))
            )
            or 0
        )
        report.quarantine_rows = int(
            await session.scalar(select(func.count()).select_from(GpsTelemetryQuarantine)) or 0
        )
        report.constraint_validated = await _constraint_validated(session)

    async def _namespaces(self) -> list[tuple[str, str | None]]:
        assert self._redis is not None
        projection = ProjectionRepository(
            self._redis,
            prefix=self._prefix,
            max_future_skew_seconds=self._options.max_future_skew_seconds,
        )
        namespaces: list[tuple[str, str | None]] = []
        if await projection.legacy_exists():
            namespaces.append(("legacy", None))
        namespaces.extend((name, name) for name in await projection.list_namespaces())
        return namespaces

    def _repairer(self) -> PoisonedLocationRepair:
        assert self._redis is not None
        return PoisonedLocationRepair(
            self._redis,
            prefix=self._prefix,
            max_future_skew_seconds=self._options.max_future_skew_seconds,
        )

    async def _count_redis(self, report: RemediationReport) -> None:
        repairer = self._repairer()
        for label, namespace in await self._namespaces():
            total = 0
            async for batch in repairer.scan_poisoned(namespace):
                total += len(batch)
            report.redis_poisoned[label] = total

    # ------------------------------------------------------------------
    # execution
    # ------------------------------------------------------------------
    async def execute(self) -> RemediationReport:
        """Quarantine, heal geofence state and repair Redis. Resumable."""
        report = RemediationReport(
            dry_run=False, max_future_skew_seconds=self._options.max_future_skew_seconds
        )
        # The lock lives in a transaction that stays open (and idle) for the
        # whole run on its own connection; it is released by the rollback.
        async with self._session_factory() as lock_session:
            locked = await lock_session.scalar(
                select(func.pg_try_advisory_xact_lock(REMEDIATION_LOCK))
            )
            if not locked:
                raise RemediationLockedError("another telemetry remediation is running")
            try:
                run_id = await self._start_run()
                report.run_id = str(run_id)
                try:
                    await self._execute(run_id, report)
                except BaseException as exc:
                    await self._finish_run(run_id, report, error=exc)
                    raise
                await self._finish_run(run_id, report, error=None)
            finally:
                await lock_session.rollback()
        return report

    async def _start_run(self) -> UUID:
        async with self._session_factory() as session:
            # Runs left "running" by a crashed process: their work is
            # idempotent and simply continues in this run.
            await session.execute(
                update(TelemetryRemediationRun)
                .where(TelemetryRemediationRun.status == "running")
                .values(status="interrupted", finished_at=func.now())
            )
            run = TelemetryRemediationRun(
                status="running",
                phase="quarantine",
                operator=self._options.operator[:200],
                reason=(self._options.reason or None) and self._options.reason[:300],
                max_future_skew_seconds=self._options.max_future_skew_seconds,
                batch_size=self._options.batch_size,
                repair_redis=self._options.repair_redis,
            )
            session.add(run)
            await session.flush()
            AuditService(session).record(
                AuditAction.TELEMETRY_REMEDIATION_STARTED,
                resource_type="telemetry_remediation_run",
                resource_id=run.id,
                details={
                    "max_future_skew_seconds": self._options.max_future_skew_seconds,
                    "batch_size": self._options.batch_size,
                    "repair_redis": self._options.repair_redis,
                    "reason": self._options.reason,
                },
                actor_label=f"{_ACTOR}:{self._options.operator}"[:200],
            )
            await session.commit()
            return run.id

    async def _execute(self, run_id: UUID, report: RemediationReport) -> None:
        complete = await self._quarantine_telemetry(run_id, report)
        await self._set_phase(run_id, "geofence_state", report)
        complete = await self._repair_geofence_states(report) and complete
        if self._options.repair_redis and self._redis is not None:
            await self._set_phase(run_id, "redis", report)
            await self._repair_redis(report)
        report.complete = complete

    async def _set_phase(self, run_id: UUID, phase: str, report: RemediationReport) -> None:
        async with self._session_factory() as session:
            await session.execute(
                update(TelemetryRemediationRun)
                .where(TelemetryRemediationRun.id == run_id)
                .values(phase=phase, **_counters(report))
            )
            await session.commit()

    def _batches_left(self, used: int) -> bool:
        return self._options.max_batches is None or used < self._options.max_batches

    async def _quarantine_telemetry(self, run_id: UUID, report: RemediationReport) -> bool:
        """Move poisoned rows batch by batch. Returns ``True`` when none remain."""
        detail = (
            f"recorded_at more than {self._options.max_future_skew_seconds} s after received_at"
        )
        batches = 0
        while self._batches_left(batches):
            async with self._session_factory() as session:
                ids = list(
                    (
                        await session.scalars(
                            select(GpsTelemetry.event_id)
                            .where(self._poisoned_telemetry())
                            .order_by(GpsTelemetry.event_id)
                            .limit(self._options.batch_size)
                            .with_for_update(skip_locked=True)
                        )
                    ).all()
                )
                if not ids:
                    return True
                columns = [
                    GpsTelemetry.event_id,
                    GpsTelemetry.vehicle_id,
                    GpsTelemetry.shipment_id,
                    GpsTelemetry.latitude,
                    GpsTelemetry.longitude,
                    GpsTelemetry.speed_kmh,
                    GpsTelemetry.heading,
                    GpsTelemetry.recorded_at,
                    GpsTelemetry.received_at,
                    GpsTelemetry.schema_version,
                ]
                source = select(
                    *columns,
                    _literal(EventTimeViolation.FUTURE_TIMESTAMP.value),
                    _literal(detail),
                    _literal(self._options.max_future_skew_seconds),
                    _literal(run_id),
                ).where(GpsTelemetry.event_id.in_(ids))
                await session.execute(
                    pg_insert(GpsTelemetryQuarantine)
                    .from_select(
                        [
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
                            "reason",
                            "detail",
                            "max_future_skew_seconds",
                            "run_id",
                        ],
                        source,
                    )
                    .on_conflict_do_nothing(index_elements=["event_id"])
                )
                # Delete only rows whose quarantine copy now exists.
                deleted = (
                    await session.execute(
                        delete(GpsTelemetry)
                        .where(
                            GpsTelemetry.event_id.in_(ids),
                            select(GpsTelemetryQuarantine.event_id)
                            .where(GpsTelemetryQuarantine.event_id == GpsTelemetry.event_id)
                            .exists(),
                        )
                        .returning(GpsTelemetry.event_id)
                    )
                ).all()
                report.telemetry_quarantined += len(deleted)
                await session.execute(
                    update(TelemetryRemediationRun)
                    .where(TelemetryRemediationRun.id == run_id)
                    .values(**_counters(report))
                )
                await session.commit()
            TELEMETRY_REMEDIATION.labels("quarantine", "moved").inc(len(deleted))
            batches += 1
            logger.info(
                "Remediation %s quarantined %d rows (total %d)",
                run_id,
                len(deleted),
                report.telemetry_quarantined,
            )
        return False

    async def _repair_geofence_states(self, report: RemediationReport) -> bool:
        batches = 0
        while self._batches_left(batches):
            now = self._clock()
            limit = now + self._skew
            async with self._session_factory() as session:
                candidates = (
                    select(GeofenceVehicleState.geofence_id, GeofenceVehicleState.vehicle_id)
                    .where(self._poisoned_states(limit))
                    .limit(self._options.batch_size)
                    .with_for_update(skip_locked=True)
                    .subquery()
                )
                state = GeofenceVehicleState
                future_last = state.last_recorded_at > limit
                future_pending = and_(state.pending_since.is_not(None), state.pending_since > limit)
                future_change = and_(
                    state.state_changed_at.is_not(None), state.state_changed_at > limit
                )
                # Mirrors heal_future_snapshot (zone_state is never touched).
                result = await session.execute(
                    update(state)
                    .where(
                        state.geofence_id == candidates.c.geofence_id,
                        state.vehicle_id == candidates.c.vehicle_id,
                    )
                    .values(
                        last_recorded_at=case((future_last, EPOCH), else_=state.last_recorded_at),
                        last_event_id=case((future_last, NIL_EVENT_ID), else_=state.last_event_id),
                        pending_state=case((future_pending, None), else_=state.pending_state),
                        pending_since=case((future_pending, None), else_=state.pending_since),
                        state_changed_at=case((future_change, now), else_=state.state_changed_at),
                        updated_at=func.now(),
                    )
                    .returning(state.geofence_id)
                    .execution_options(synchronize_session=False)
                )
                repaired = len(result.all())
                await session.commit()
            if repaired == 0:
                return True
            report.geofence_states_repaired += repaired
            TELEMETRY_REMEDIATION.labels("geofence_state", "repaired").inc(repaired)
            batches += 1
        return False

    async def _repair_redis(self, report: RemediationReport) -> None:
        repairer = self._repairer()
        for label, namespace in await self._namespaces():
            found = 0
            async for batch in repairer.scan_poisoned(namespace):
                found += len(batch)
                for vehicle_id in batch:
                    async with self._session_factory() as session:
                        row = await GpsTelemetryRepository(
                            session,
                            max_future_skew_seconds=self._options.max_future_skew_seconds,
                        ).newest_valid(vehicle_id)
                    replacement = to_live_write(row) if row is not None else None
                    outcome = await repairer.repair(vehicle_id, namespace, replacement)
                    TELEMETRY_REMEDIATION.labels("redis", outcome.value).inc()
                    if outcome is RepairOutcome.REPLACED:
                        report.redis_replaced += 1
                    elif outcome is RepairOutcome.REMOVED:
                        report.redis_removed += 1
                    else:
                        report.redis_skipped += 1
            report.redis_poisoned[label] = found

    async def _finish_run(
        self, run_id: UUID, report: RemediationReport, *, error: BaseException | None
    ) -> None:
        status = "succeeded" if error is None else "failed"
        try:
            async with self._session_factory() as session:
                await session.execute(
                    update(TelemetryRemediationRun)
                    .where(TelemetryRemediationRun.id == run_id)
                    .values(
                        status=status,
                        finished_at=func.now(),
                        last_error=None if error is None else type(error).__name__[:500],
                        **_counters(report),
                    )
                )
                AuditService(session).record(
                    AuditAction.TELEMETRY_REMEDIATION_COMPLETED
                    if error is None
                    else AuditAction.TELEMETRY_REMEDIATION_FAILED,
                    resource_type="telemetry_remediation_run",
                    resource_id=run_id,
                    outcome="success" if error is None else "failure",
                    details={**_counters(report), "complete": report.complete},
                    actor_label=f"{_ACTOR}:{self._options.operator}"[:200],
                )
                await session.commit()
        except Exception:  # never mask the original failure
            if error is None:
                raise
            logger.exception("Could not record the failure of remediation run %s", run_id)

    # ------------------------------------------------------------------
    # constraint validation
    # ------------------------------------------------------------------
    async def validate_constraint(self) -> bool:
        """``VALIDATE CONSTRAINT``; ``False`` (with nothing changed) if rows violate it."""
        async with self._session_factory() as session:
            try:
                await session.execute(
                    text(f"ALTER TABLE gps_telemetry VALIDATE CONSTRAINT {CONSTRAINT_NAME}")
                )
            except IntegrityError:
                await session.rollback()
                logger.warning("Constraint %s is still violated by legacy rows", CONSTRAINT_NAME)
                return False
            AuditService(session).record(
                AuditAction.TELEMETRY_CONSTRAINT_VALIDATED,
                resource_type="constraint",
                resource_id=None,
                details={"constraint": CONSTRAINT_NAME},
                actor_label=f"{_ACTOR}:{self._options.operator}"[:200],
            )
            await session.commit()
        return True


async def _constraint_validated(session: AsyncSession) -> bool | None:
    value = await session.scalar(
        text("SELECT convalidated FROM pg_constraint WHERE conname = :name").bindparams(
            name=CONSTRAINT_NAME
        )
    )
    return None if value is None else bool(value)


def _counters(report: RemediationReport) -> dict[str, int]:
    return {
        "telemetry_quarantined": report.telemetry_quarantined,
        "geofence_states_repaired": report.geofence_states_repaired,
        "redis_entries_replaced": report.redis_replaced,
        "redis_entries_removed": report.redis_removed,
        "redis_entries_skipped": report.redis_skipped,
    }


def _literal(value: object) -> Any:
    if isinstance(value, int):
        return literal(value, type_=Integer())
    if isinstance(value, UUID):
        return literal(value, type_=Uuid())
    return literal(str(value), type_=String())
