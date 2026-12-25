"""Configuration of scheduled reports, and access to what they produced."""

from __future__ import annotations

import asyncio
import gzip
from collections.abc import Collection, Sequence
from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import undefer

from app.core.config import Settings
from app.core.exceptions import (
    AuthorizationError,
    ConflictError,
    InvalidQueryError,
    NotFoundError,
)
from app.models.enums import ReportKind, ReportRunStatus
from app.models.organization import Organization
from app.models.report import ReportRecipient, ReportRun, ReportSchedule
from app.schemas.common import Page
from app.schemas.report import (
    ReportRunRead,
    ReportScheduleCreate,
    ReportScheduleRead,
    ReportScheduleUpdate,
)
from app.security.permissions import Permission
from app.services.analytics.exports import EXPORTS, report_filename
from app.services.analytics.periods import time_zone
from app.services.analytics.timing import next_run
from app.services.audit import AuditAction, AuditService
from app.services.notifications.recipients import load_candidates
from app.services.organizations import organization_settings
from app.services.pagination import build_page
from app.services.transactions import commit_session

SCHEDULE_NOT_FOUND = "Report schedule not found."
RUN_NOT_FOUND = "Report not found."


class ReportScheduleService:
    def __init__(
        self,
        session: AsyncSession,
        settings: Settings,
        organization_id: UUID,
        user_id: UUID | None,
        permissions: frozenset[Permission],
    ) -> None:
        self._session = session
        self._settings = settings
        self._organization_id = organization_id
        self._user_id = user_id
        self._permissions = permissions
        self._audit = AuditService(session)

    # -- schedules -------------------------------------------------------------------

    async def page(self, *, page: int, page_size: int) -> Page[ReportScheduleRead]:
        owned = ReportSchedule.organization_id == self._organization_id
        total = await self._session.scalar(
            select(func.count()).select_from(ReportSchedule).where(owned)
        )
        schedules = list(
            await self._session.scalars(
                select(ReportSchedule)
                .where(owned)
                .order_by(ReportSchedule.name, ReportSchedule.id)
                .limit(page_size)
                .offset((page - 1) * page_size)
            )
        )
        recipients = await self._recipients([schedule.id for schedule in schedules])
        items = [self._read(schedule, recipients.get(schedule.id, [])) for schedule in schedules]
        return build_page(items, int(total or 0), page, page_size)

    async def get(self, schedule_id: UUID) -> ReportScheduleRead:
        schedule = await self._schedule(schedule_id)
        return self._read(schedule, (await self._recipients([schedule_id])).get(schedule_id, []))

    async def create(self, data: ReportScheduleCreate) -> ReportScheduleRead:
        self._require(data.report)
        # Serialises creation per organization; the limit holds for parallel requests.
        await self._session.execute(
            select(Organization.id)
            .where(Organization.id == self._organization_id)
            .with_for_update(key_share=True)
        )
        existing = await self._session.scalar(
            select(func.count())
            .select_from(ReportSchedule)
            .where(ReportSchedule.organization_id == self._organization_id)
        )
        limit = self._settings.report_max_schedules_per_organization
        if (existing or 0) >= limit:
            raise ConflictError(f"An organization can have at most {limit} report schedules.")
        await self._check_recipients(data.recipient_ids, data.report)
        schedule = ReportSchedule(
            id=uuid4(),
            organization_id=self._organization_id,
            created_by_user_id=self._user_id,
            **data.model_dump(exclude={"recipient_ids"}),
        )
        await self._plan(schedule)
        self._session.add(schedule)
        await self._session.flush()
        self._add_recipients(schedule.id, data.recipient_ids)
        self._audit.record(
            AuditAction.REPORT_SCHEDULE_CREATE,
            resource_type="report_schedule",
            resource_id=schedule.id,
            details=data.model_dump(mode="json"),
        )
        await commit_session(self._session)
        return await self.get(schedule.id)

    async def update(self, schedule_id: UUID, data: ReportScheduleUpdate) -> ReportScheduleRead:
        schedule = await self._schedule(schedule_id, lock=True)
        self._require(schedule.report)
        changes = data.model_dump(exclude_unset=True)
        recipients = changes.pop("recipient_ids", None)
        if recipients is not None:
            await self._check_recipients(recipients, schedule.report)
            await self._session.execute(
                delete(ReportRecipient).where(
                    ReportRecipient.schedule_id == schedule_id,
                    ReportRecipient.organization_id == self._organization_id,
                )
            )
            self._add_recipients(schedule_id, recipients)
        for name, value in changes.items():
            setattr(schedule, name, value)
        if changes.keys() & {"enabled", "frequency", "hour"}:
            await self._plan(schedule)
        self._audit.record(
            AuditAction.REPORT_SCHEDULE_UPDATE,
            resource_type="report_schedule",
            resource_id=schedule_id,
            details={"changed": data.model_dump(mode="json", exclude_unset=True)},
        )
        await commit_session(self._session)
        self._session.expire(schedule)
        return await self.get(schedule_id)

    async def delete(self, schedule_id: UUID) -> None:
        """Deletes its runs and their files as well."""
        schedule = await self._schedule(schedule_id, lock=True)
        self._audit.record(
            AuditAction.REPORT_SCHEDULE_DELETE,
            resource_type="report_schedule",
            resource_id=schedule_id,
            details={"name": schedule.name, "report": schedule.report.value},
        )
        await self._session.delete(schedule)
        await commit_session(self._session)

    # -- runs ------------------------------------------------------------------------

    async def runs(
        self,
        *,
        schedule_id: UUID | None,
        status: ReportRunStatus | None,
        page: int,
        page_size: int,
    ) -> Page[ReportRunRead]:
        conditions = [ReportRun.organization_id == self._organization_id]
        if schedule_id is not None:
            conditions.append(ReportRun.schedule_id == schedule_id)
        if status is not None:
            conditions.append(ReportRun.status == status)
        total = await self._session.scalar(
            select(func.count()).select_from(ReportRun).where(*conditions)
        )
        rows = await self._session.scalars(
            select(ReportRun)
            .where(*conditions)
            .order_by(ReportRun.created_at.desc(), ReportRun.id)
            .limit(page_size)
            .offset((page - 1) * page_size)
        )
        items = [ReportRunRead.model_validate(row) for row in rows]
        return build_page(items, int(total or 0), page, page_size)

    async def download(self, run_id: UUID) -> tuple[str, bytes]:
        """File name and content of a finished run."""
        run = await self._session.scalar(
            select(ReportRun)
            .options(undefer(ReportRun.content))
            .where(ReportRun.id == run_id, ReportRun.organization_id == self._organization_id)
        )
        if run is None:
            raise NotFoundError(RUN_NOT_FOUND)
        self._require(run.report)
        if run.content is None:
            raise ConflictError(f"This report has no file: it is {run.status.value}.")
        filename = report_filename(run.report, run.first_day, run.last_day)
        content = await asyncio.to_thread(gzip.decompress, run.content)
        self._audit.record(
            AuditAction.REPORT_DOWNLOAD,
            resource_type="report",
            resource_id=run_id,
            details={"report": run.report.value, "rows": run.row_count},
        )
        await commit_session(self._session)
        return filename, content

    # -- helpers ---------------------------------------------------------------------

    def _require(self, report: ReportKind) -> None:
        """Who may not read the data may neither order nor fetch a report of it."""
        if not EXPORTS[report].permissions <= self._permissions:
            raise AuthorizationError("You do not have permission to perform this action.")

    async def _schedule(self, schedule_id: UUID, *, lock: bool = False) -> ReportSchedule:
        statement = select(ReportSchedule).where(
            ReportSchedule.id == schedule_id,
            ReportSchedule.organization_id == self._organization_id,
        )
        schedule = await self._session.scalar(statement.with_for_update() if lock else statement)
        if schedule is None:
            raise NotFoundError(SCHEDULE_NOT_FOUND)
        return schedule

    async def _plan(self, schedule: ReportSchedule) -> None:
        if not schedule.enabled:
            schedule.next_run_at = None
            return
        settings = await organization_settings(self._session, self._organization_id)
        schedule.next_run_at = next_run(
            schedule.frequency, schedule.hour, time_zone(settings.timezone), datetime.now(UTC)
        )

    async def _check_recipients(self, user_ids: Collection[UUID], report: ReportKind) -> None:
        needed = EXPORTS[report].permissions
        allowed = {
            candidate.user_id
            for candidate in await load_candidates(self._session, self._organization_id)
            if needed <= candidate.permissions
        }
        if unknown := sorted(str(user_id) for user_id in set(user_ids) - allowed):
            # The same answer for a stranger and for nobody at all.
            raise InvalidQueryError(
                f"Not a member who may read this report: {', '.join(unknown[:5])}."
            )

    def _add_recipients(self, schedule_id: UUID, user_ids: Collection[UUID]) -> None:
        self._session.add_all(
            ReportRecipient(
                organization_id=self._organization_id, schedule_id=schedule_id, user_id=user_id
            )
            for user_id in sorted(set(user_ids))
        )

    async def _recipients(self, schedule_ids: Sequence[UUID]) -> dict[UUID, list[UUID]]:
        found: dict[UUID, list[UUID]] = {}
        rows = await self._session.execute(
            select(ReportRecipient.schedule_id, ReportRecipient.user_id)
            .where(
                ReportRecipient.organization_id == self._organization_id,
                ReportRecipient.schedule_id.in_(schedule_ids),
            )
            .order_by(ReportRecipient.user_id)
        )
        for schedule_id, user_id in rows:
            found.setdefault(schedule_id, []).append(user_id)
        return found

    @staticmethod
    def _read(schedule: ReportSchedule, recipient_ids: list[UUID]) -> ReportScheduleRead:
        return ReportScheduleRead(
            id=schedule.id,
            name=schedule.name,
            report=schedule.report,
            frequency=schedule.frequency,
            hour=schedule.hour,
            enabled=schedule.enabled,
            email=schedule.email,
            next_run_at=schedule.next_run_at,
            recipient_ids=recipient_ids,
            created_at=schedule.created_at,
            updated_at=schedule.updated_at,
        )
