"""Persistence for durable audit events."""

from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID

from sqlalchemy import ColumnElement, Select, String, and_, func, literal_column, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.user import AuditEvent


@dataclass(frozen=True, slots=True)
class ActivitySubject:
    """A resource whose history is read: events on it, and events naming it."""

    kind: Literal["vehicle", "driver", "device"]
    id: UUID

    def clause(self) -> ColumnElement[bool]:
        # A literal, so the partial expression indexes ix_audit_events_about_* match.
        mentioned: ColumnElement[str] = literal_column(
            f"(audit_events.details ->> '{self.kind}_id')", String
        )
        return or_(
            and_(AuditEvent.resource_type == self.kind, AuditEvent.resource_id == str(self.id)),
            mentioned == str(self.id),
        )


@dataclass(frozen=True, slots=True)
class FailureCount:
    """Refused uses of one device credential for one reason."""

    key_id: str
    reason: str
    count: int
    first_at: datetime
    last_at: datetime


@dataclass(frozen=True, slots=True)
class AuditFilters:
    organization_id: UUID | None = None
    #: Also match events that belong to no organization.
    include_platform_events: bool = False
    action: str | None = None
    resource_type: str | None = None
    resource_id: str | None = None
    actor_user_id: UUID | None = None
    outcome: str | None = None
    occurred_from: datetime | None = None
    occurred_to: datetime | None = None
    subject: ActivitySubject | None = None
    exclude_resource_type: str | None = None

    def clauses(self) -> list[ColumnElement[bool]]:
        clauses: list[ColumnElement[bool]] = []
        if self.organization_id is not None:
            owned = AuditEvent.organization_id == self.organization_id
            if not self.include_platform_events:
                clauses.append(owned)
            elif self.subject is None:
                clauses.append(or_(owned, AuditEvent.organization_id.is_(None)))
            else:
                # The same condition, but not indexable: the planner would
                # otherwise also read the organization's whole index.
                clauses.append(
                    func.coalesce(AuditEvent.organization_id, self.organization_id)
                    == self.organization_id
                )
        for column, value in (
            (AuditEvent.action, self.action),
            (AuditEvent.resource_type, self.resource_type),
            (AuditEvent.resource_id, self.resource_id),
            (AuditEvent.actor_user_id, self.actor_user_id),
            (AuditEvent.outcome, self.outcome),
        ):
            if value is not None:
                clauses.append(column == value)
        if self.occurred_from is not None:
            clauses.append(AuditEvent.occurred_at >= self.occurred_from)
        if self.occurred_to is not None:
            clauses.append(AuditEvent.occurred_at < self.occurred_to)
        if self.subject is not None:
            clauses.append(self.subject.clause())
        if self.exclude_resource_type is not None:
            clauses.append(AuditEvent.resource_type != self.exclude_resource_type)
        return clauses


class AuditRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, event: AuditEvent) -> None:
        self._session.add(event)

    async def list_page(
        self, filters: AuditFilters, *, offset: int, limit: int
    ) -> tuple[list[AuditEvent], int]:
        clauses = filters.clauses()
        total = await self._session.scalar(
            select(func.count()).select_from(AuditEvent).where(*clauses)
        )
        page = select(AuditEvent)
        if filters.subject is None:
            page = page.where(*clauses)
        else:
            # Collect the subject's own events first. Left to itself the planner
            # may read every newer event of the deployment to find a few of them.
            own = select(AuditEvent.id).where(*clauses).cte("own")
            page = page.where(AuditEvent.id.in_(select(own.prefix_with("MATERIALIZED").c.id)))
        rows = await self._session.execute(
            page.order_by(AuditEvent.occurred_at.desc(), AuditEvent.id).offset(offset).limit(limit)
        )
        return list(rows.scalars()), int(total or 0)

    async def device_failures(
        self, organization_id: UUID, *, since: datetime, key_ids: list[str] | None = None
    ) -> list[FailureCount]:
        """Refused device authentications and reports, per credential and reason.

        Refusals caused by the organization being inactive say nothing about the
        device and are left out.
        """
        key_id = AuditEvent.details["key_id"].astext
        reason = AuditEvent.details["reason"].astext
        filters: list[ColumnElement[bool]] = [
            AuditEvent.organization_id == organization_id,
            AuditEvent.occurred_at >= since,
            AuditEvent.action.in_(("device.auth_failed", "gps.ingest_denied")),
            key_id.is_not(None),
            reason != "organization_inactive",
        ]
        if key_ids is not None:
            filters.append(key_id.in_(key_ids))
        counts = (
            select(
                key_id.label("key_id"),
                reason.label("reason"),
                AuditEvent.occurred_at.label("occurred_at"),
            )
            .where(*filters)
            .subquery()
        )
        statement: Select[str, str, int, datetime, datetime] = select(
            counts.c.key_id,
            counts.c.reason,
            func.count(),
            func.min(counts.c.occurred_at),
            func.max(counts.c.occurred_at),
        ).group_by(counts.c.key_id, counts.c.reason)
        rows = await self._session.execute(statement)
        return [
            FailureCount(
                key_id=row[0], reason=row[1], count=row[2], first_at=row[3], last_at=row[4]
            )
            for row in rows
        ]

    async def for_actor(self, actor_user_id: UUID) -> list[AuditEvent]:
        rows = await self._session.execute(
            select(AuditEvent)
            .where(AuditEvent.actor_user_id == actor_user_id)
            .order_by(AuditEvent.occurred_at)
        )
        return list(rows.scalars())
