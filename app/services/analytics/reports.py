"""Scheduled reports: plan, claim, produce, announce.

The state is in PostgreSQL. ``report_runs`` has one row per schedule and period
(a unique constraint), so any number of workers may notice that a report is due.
A run is claimed with a lease and an incremented ``attempts``, the fencing
token: a worker that lost its lease cannot record a result. The file, the
result and the notifications are committed together, so a report is announced
if and only if it can be downloaded, and once.

After an outage only the latest period is produced. Older ones can be exported
at any time (``GET /analytics/exports/{report}``).
"""

from __future__ import annotations

import asyncio
import gzip
import logging
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import ColumnElement, and_, delete, insert, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.context import bind_log_context, correlation_scope
from app.core.exceptions import InvalidQueryError
from app.models.enums import (
    AlertSeverity,
    NotificationCategory,
    NotificationChannel,
    OrganizationStatus,
    ReportKind,
    ReportRunStatus,
)
from app.models.notification import Notification, NotificationDelivery
from app.models.organization import Organization
from app.models.report import ReportRecipient, ReportRun, ReportSchedule
from app.observability.metrics import NOTIFICATIONS_CREATED, REPORT_RUNS
from app.security.tenancy import tenant_scope
from app.services.analytics.exports import (
    EXPORTS,
    ExportFile,
    ExportTooLargeError,
    export_report,
)
from app.services.analytics.periods import time_zone
from app.services.analytics.service import AnalyticsQuery, AnalyticsService, is_timeout
from app.services.analytics.timing import latest_run, next_run, period_before
from app.services.notifications.dispatcher import connection_failed
from app.services.notifications.recipients import Directory
from app.services.organizations import settings_of

logger = logging.getLogger(__name__)

PLAN_BATCH = 100
PURGE_BATCH = 200
_MAX_BACKOFF_SECONDS = 3600.0
TITLES: dict[ReportKind, str] = {
    ReportKind.FLEET_UTILIZATION: "Fleet utilization",
    ReportKind.DRIVER_PERFORMANCE: "Driver performance",
    ReportKind.SHIPMENT_DELIVERY: "Shipment delivery performance",
    ReportKind.DELAY_ANALYSIS: "Delay analysis",
    ReportKind.ROUTE_PERFORMANCE: "Route performance",
}


@dataclass(frozen=True, slots=True)
class Claim:
    id: UUID
    organization_id: UUID
    schedule_id: UUID
    attempts: int
    report: ReportKind
    first_day: date
    last_day: date
    timezone: str


class RunFailedError(Exception):
    """This run can never succeed. ``code`` is stored and shown."""

    def __init__(self, code: str, *, announce: bool = True) -> None:
        super().__init__(code)
        self.code = code
        #: False when the recipients have no reason to expect the report.
        self.announce = announce


class ReportRunner:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        *,
        worker_id: str,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings
        self._worker_id = worker_id
        self._clock = clock
        self._lease = timedelta(seconds=settings.report_lease_seconds)

    async def run_batch(self) -> bool:
        """Plan what is due and produce one report; whether there may be more."""
        planned = await self.plan()
        claim = await self._claim()
        if claim is not None:
            await self._run(claim)
        return claim is not None or planned >= PLAN_BATCH

    # -- planning --------------------------------------------------------------------

    async def plan(self) -> int:
        """Turn due schedules into runs and move them to their next time."""
        now = self._clock()
        async with self._session_factory() as session:
            due = list(
                await session.execute(
                    select(ReportSchedule, Organization)
                    .join(Organization, Organization.id == ReportSchedule.organization_id)
                    .where(ReportSchedule.enabled, ReportSchedule.next_run_at <= now)
                    .order_by(ReportSchedule.next_run_at)
                    .limit(PLAN_BATCH)
                    .with_for_update(of=ReportSchedule, skip_locked=True)
                )
            )
            for schedule, organization in due:
                try:
                    zone = time_zone(settings_of(organization).timezone)
                except (InvalidQueryError, ValueError) as exc:
                    # Settings are validated when they are saved. If this happens
                    # all the same, it must not stop everybody else's reports.
                    logger.error(
                        "Report schedule %s postponed: unreadable organization settings (%s)",
                        schedule.id,
                        type(exc).__name__,
                    )
                    schedule.next_run_at = now + timedelta(hours=1)
                    continue
                if organization.status is OrganizationStatus.ACTIVE:
                    run = latest_run(schedule.frequency, schedule.hour, zone, now)
                    first_day, last_day = period_before(schedule.frequency, run, zone)
                    await session.execute(
                        pg_insert(ReportRun)
                        .values(
                            id=uuid4(),
                            organization_id=schedule.organization_id,
                            schedule_id=schedule.id,
                            report=schedule.report,
                            first_day=first_day,
                            last_day=last_day,
                            timezone=zone.key,
                            next_attempt_at=now,
                            created_at=now,
                        )
                        .on_conflict_do_nothing(constraint="uq_report_runs_period")
                    )
                schedule.next_run_at = next_run(schedule.frequency, schedule.hour, zone, now)
            await session.commit()
        return len(due)

    # -- one run ---------------------------------------------------------------------

    async def _claim(self) -> Claim | None:
        now = self._clock()
        due = (
            select(ReportRun.id)
            .where(
                or_(
                    and_(
                        ReportRun.status == ReportRunStatus.PENDING,
                        ReportRun.next_attempt_at <= now,
                    ),
                    and_(
                        ReportRun.status == ReportRunStatus.RUNNING,
                        ReportRun.lease_expires_at < now,
                    ),
                )
            )
            .order_by(ReportRun.next_attempt_at)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        async with self._session_factory() as session:
            row = (
                await session.execute(
                    update(ReportRun)
                    .where(ReportRun.id.in_(due.scalar_subquery()))
                    .values(
                        status=ReportRunStatus.RUNNING,
                        attempts=ReportRun.attempts + 1,
                        locked_by=self._worker_id,
                        lease_expires_at=now + self._lease,
                    )
                    .returning(
                        ReportRun.id,
                        ReportRun.organization_id,
                        ReportRun.schedule_id,
                        ReportRun.attempts,
                        ReportRun.report,
                        ReportRun.first_day,
                        ReportRun.last_day,
                        ReportRun.timezone,
                    )
                    .execution_options(synchronize_session=False)
                )
            ).first()
            await session.commit()
        return None if row is None else Claim(**row._mapping)

    async def _run(self, claim: Claim) -> None:
        with correlation_scope(f"report:{claim.id}"), tenant_scope(claim.organization_id):
            bind_log_context(organization_id=claim.organization_id)
            try:
                if claim.attempts > self._settings.report_max_attempts:
                    # No attempt ended with a result: the report itself may be
                    # what kills the worker.
                    raise RunFailedError("worker_lost")
                file = await self._produce(claim)
                content = await asyncio.to_thread(gzip.compress, file.content, 6)
            except RunFailedError as exc:
                await self._fail(claim, exc.code, announce=exc.announce)
            except ExportTooLargeError:
                await self._fail(claim, "too_many_rows")
            except InvalidQueryError:
                await self._fail(claim, "invalid_period")
            except Exception as exc:
                if connection_failed(exc):
                    raise  # the lease ends and the run is claimed again
                code = "database_timeout" if is_timeout(exc) else "internal_error"
                # The type only: a message can quote data.
                logger.error("Scheduled report failed (%s)", type(exc).__name__)
                if claim.attempts >= self._settings.report_max_attempts:
                    await self._fail(claim, code)
                else:
                    await self._retry(claim, code)
            else:
                await self._succeed(claim, file, content)

    async def _produce(self, claim: Claim) -> ExportFile:
        async with self._session_factory() as session:
            row = (
                await session.execute(
                    select(ReportSchedule.enabled, Organization.status)
                    .join(Organization, Organization.id == ReportSchedule.organization_id)
                    .where(ReportSchedule.id == claim.schedule_id)
                )
            ).first()
            await session.rollback()
            if row is None or not row.enabled:
                raise RunFailedError("schedule_disabled", announce=False)
            if row.status is not OrganizationStatus.ACTIVE:
                raise RunFailedError("organization_inactive", announce=False)
            service = AnalyticsService(
                session, self._settings, claim.organization_id, clock=self._clock
            )
            query = AnalyticsQuery(
                date_from=claim.first_day, date_to=claim.last_day, timezone=claim.timezone
            )
            return await export_report(
                service, claim.report, query, max_rows=self._settings.analytics_export_max_rows
            )

    # -- results ---------------------------------------------------------------------

    def _current(self, claim: Claim) -> tuple[ColumnElement[bool], ...]:
        return (
            ReportRun.id == claim.id,
            ReportRun.attempts == claim.attempts,
            ReportRun.status == ReportRunStatus.RUNNING,
            ReportRun.locked_by == self._worker_id,
        )

    async def _settle(
        self, session: AsyncSession, claim: Claim, outcome: str, **values: object
    ) -> bool:
        """Record a result, unless another worker has taken the run over."""
        found = await session.scalar(
            update(ReportRun)
            .where(*self._current(claim))
            .values(locked_by=None, lease_expires_at=None, **values)
            .returning(ReportRun.id)
            .execution_options(synchronize_session=False)
        )
        if found is None:
            await session.rollback()
            REPORT_RUNS.labels(claim.report.value, "lost").inc()
            logger.warning("Result %s of a scheduled report discarded: lease lost", outcome)
            return False
        return True

    async def _succeed(self, claim: Claim, file: ExportFile, content: bytes) -> None:
        now = self._clock()
        async with self._session_factory() as session:
            if not await self._settle(
                session,
                claim,
                "succeeded",
                status=ReportRunStatus.SUCCEEDED,
                content=content,
                row_count=file.rows,
                last_error=None,
                finished_at=now,
            ):
                return
            created = await self._announce(session, claim, now, failed=False)
            await session.commit()
        self._count(claim, "succeeded", created)

    async def _fail(self, claim: Claim, code: str, *, announce: bool = True) -> None:
        now = self._clock()
        async with self._session_factory() as session:
            if not await self._settle(
                session,
                claim,
                "failed",
                status=ReportRunStatus.FAILED,
                last_error=code,
                finished_at=now,
            ):
                return
            created = await self._announce(session, claim, now, failed=True) if announce else {}
            await session.commit()
        # What somebody switched off is no failure to look into.
        self._count(claim, "failed" if announce else "skipped", created)
        logger.log(
            logging.WARNING if announce else logging.INFO, "Scheduled report given up: %s", code
        )

    async def _retry(self, claim: Claim, code: str) -> None:
        doubled = self._settings.report_retry_backoff_seconds * 2.0 ** min(claim.attempts - 1, 20)
        pause = timedelta(seconds=min(doubled, _MAX_BACKOFF_SECONDS))
        async with self._session_factory() as session:
            if not await self._settle(
                session,
                claim,
                "retry",
                status=ReportRunStatus.PENDING,
                last_error=code,
                next_attempt_at=self._clock() + pause,
            ):
                return
            await session.commit()
        self._count(claim, "retry", {})

    def _count(self, claim: Claim, outcome: str, created: dict[AlertSeverity, int]) -> None:
        REPORT_RUNS.labels(claim.report.value, outcome).inc()
        for severity, count in created.items():
            NOTIFICATIONS_CREATED.labels(NotificationCategory.REPORT.value, severity.value).inc(
                count
            )

    async def _announce(
        self, session: AsyncSession, claim: Claim, now: datetime, *, failed: bool
    ) -> dict[AlertSeverity, int]:
        """Tell the recipients who may read the report and want to be told, now."""
        schedule = await session.get(ReportSchedule, claim.schedule_id)
        if schedule is None:
            return {}
        chosen = set(
            await session.scalars(
                select(ReportRecipient.user_id).where(
                    ReportRecipient.schedule_id == claim.schedule_id,
                    ReportRecipient.organization_id == claim.organization_id,
                )
            )
        )
        severity = AlertSeverity.WARNING if failed else AlertSeverity.INFO
        directory = await Directory.load(session, claim.organization_id)
        mailing = schedule.email and self._settings.email_provider != "disabled"
        days = f"{claim.first_day:%d %b %Y}"
        if claim.last_day != claim.first_day:
            days += f" to {claim.last_day:%d %b %Y}"
        what = f"{TITLES[claim.report]}, {days}."
        rows, mailed = [], []
        for candidate in directory.candidates:
            if (
                candidate.user_id not in chosen
                or not EXPORTS[claim.report].permissions <= candidate.permissions
            ):
                continue
            choice = directory.choice(candidate, NotificationCategory.REPORT)
            # Without a preference, being chosen is what makes it theirs to know.
            in_app = choice.wants_in_app(severity) or not choice.customized
            email = mailing and choice.wants_email(severity)
            if not in_app and not email:
                continue
            identifier = uuid4()
            rows.append(
                {
                    "id": identifier,
                    "organization_id": claim.organization_id,
                    "user_id": candidate.user_id,
                    "event_id": claim.id,
                    "event_type": "report.failed" if failed else "report.ready",
                    "category": NotificationCategory.REPORT,
                    "severity": severity,
                    "title": f"Report “{schedule.name}” "
                    + ("could not be created" if failed else "is ready"),
                    # No figures: an e-mail leaves the system for good.
                    "body": what
                    + (
                        " Export it for a shorter period, or ask your administrator."
                        if failed
                        else " Sign in to FleetPulse to download it."
                    ),
                    "subject": {
                        "report_schedule_id": str(claim.schedule_id),
                        "report_run_id": str(claim.id),
                    },
                    "in_app": in_app,
                    "correlation_id": f"report:{claim.id}",
                    "occurred_at": now,
                }
            )
            if email:
                mailed.append(
                    {
                        "id": uuid4(),
                        "organization_id": claim.organization_id,
                        "notification_id": identifier,
                        "channel": NotificationChannel.EMAIL,
                    }
                )
        if rows:
            await session.execute(insert(Notification), rows)
        if mailed:
            await session.execute(insert(NotificationDelivery), mailed)
        return dict(Counter({severity: len(rows)}))

    # -- housekeeping ----------------------------------------------------------------

    async def purge(self) -> int:
        """Delete finished runs, with their files, after the retention time."""
        before = self._clock() - timedelta(days=self._settings.report_retention_days)
        deleted = 0
        while True:
            async with self._session_factory() as session:
                old = (
                    select(ReportRun.id)
                    .where(ReportRun.finished_at < before)
                    .order_by(ReportRun.finished_at)
                    .limit(PURGE_BATCH)
                    .with_for_update(skip_locked=True)
                )
                gone = await session.scalars(
                    delete(ReportRun)
                    .where(ReportRun.id.in_(old.scalar_subquery()))
                    .returning(ReportRun.id)
                    .execution_options(synchronize_session=False)
                )
                count = len(gone.all())
                await session.commit()
            deleted += count
            if count < PURGE_BATCH:
                return deleted
