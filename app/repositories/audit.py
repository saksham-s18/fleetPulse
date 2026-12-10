"""Persistence for durable audit events."""

from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.user import AuditEvent


class AuditRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, event: AuditEvent) -> None:
        self._session.add(event)

    async def list_page(self, *, offset: int, limit: int) -> tuple[list[AuditEvent], int]:
        total = await self._session.scalar(select(func.count()).select_from(AuditEvent))
        rows = await self._session.execute(
            select(AuditEvent)
            .order_by(AuditEvent.occurred_at.desc(), AuditEvent.id)
            .offset(offset)
            .limit(limit)
        )
        return list(rows.scalars()), int(total or 0)

    async def for_actor(self, actor_user_id: UUID) -> list[AuditEvent]:
        rows = await self._session.execute(
            select(AuditEvent)
            .where(AuditEvent.actor_user_id == actor_user_id)
            .order_by(AuditEvent.occurred_at)
        )
        return list(rows.scalars())
