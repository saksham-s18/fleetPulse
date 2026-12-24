"""What a signed-in member can do with their own notifications.

Every statement names the organization *and* the user, on top of the session's
tenant filter: a colleague's notification answers 404 like an unknown id.
Categories the member may no longer read are hidden, also from older entries.
"""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import ColumnElement, delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import AuthorizationError, NotFoundError
from app.models.enums import AlertSeverity, NotificationCategory
from app.models.notification import Notification, NotificationPreference
from app.schemas.common import Page
from app.schemas.notification import (
    MarkAllRead,
    NotificationRead,
    PreferenceRead,
    PreferencesRead,
    PreferencesUpdate,
    UnreadCount,
)
from app.security.principal import Principal
from app.services.notifications.catalog import CATEGORIES
from app.services.notifications.recipients import Directory
from app.services.pagination import build_page
from app.services.transactions import commit_session


class NotificationInbox:
    def __init__(self, session: AsyncSession, settings: Settings, principal: Principal) -> None:
        if principal.user_id is None or principal.organization_id is None:
            # Machines hold no notification:read; this is the second lock.
            raise AuthorizationError("Only a signed-in member has notifications.")
        self._session = session
        self._settings = settings
        self._user_id = principal.user_id
        self._organization_id = principal.organization_id
        self._categories = [
            category
            for category, rule in CATEGORIES.items()
            if principal.has_permission(rule.permission)
        ]

    def _mine(self) -> list[ColumnElement[bool]]:
        return [
            Notification.organization_id == self._organization_id,
            Notification.user_id == self._user_id,
            Notification.in_app.is_(True),
            Notification.category.in_(self._categories),
        ]

    async def list(
        self,
        *,
        page: int,
        page_size: int,
        read: bool | None = None,
        severity: AlertSeverity | None = None,
        category: NotificationCategory | None = None,
        since: datetime | None = None,
        until: datetime | None = None,
    ) -> Page[NotificationRead]:
        filters = self._mine()
        if read is not None:
            filters.append(
                Notification.read_at.is_not(None) if read else Notification.read_at.is_(None)
            )
        if severity is not None:
            filters.append(Notification.severity == severity)
        if category is not None:
            filters.append(Notification.category == category)
        if since is not None:
            filters.append(Notification.created_at >= since)
        if until is not None:
            filters.append(Notification.created_at < until)
        total = await self._session.scalar(
            select(func.count()).select_from(Notification).where(*filters)
        )
        rows = await self._session.scalars(
            select(Notification)
            .where(*filters)
            .order_by(Notification.created_at.desc(), Notification.id.desc())
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
        return build_page(
            [NotificationRead.model_validate(row) for row in rows], int(total or 0), page, page_size
        )

    async def unread(self) -> UnreadCount:
        rows = await self._session.execute(
            select(Notification.severity, func.count())
            .where(*self._mine(), Notification.read_at.is_(None))
            .group_by(Notification.severity)
        )
        counts = dict.fromkeys(AlertSeverity, 0) | dict(rows.all())
        return UnreadCount(unread=sum(counts.values()), by_severity=counts)

    async def get(self, notification_id: UUID) -> NotificationRead:
        return NotificationRead.model_validate(await self._get(notification_id))

    async def _get(self, notification_id: UUID, *, lock: bool = False) -> Notification:
        statement = select(Notification).where(*self._mine(), Notification.id == notification_id)
        if lock:
            statement = statement.with_for_update()
        found = await self._session.scalar(statement)
        if found is None:
            raise NotFoundError("Notification not found.")
        return found

    async def mark(self, notification_id: UUID, *, read: bool) -> NotificationRead:
        """Idempotent; reading again keeps the first time."""
        notification = await self._get(notification_id, lock=True)
        if read != (notification.read_at is not None):
            notification.read_at = datetime.now(UTC) if read else None
        marked = NotificationRead.model_validate(notification)
        await commit_session(self._session)
        return marked

    async def mark_all_read(self, data: MarkAllRead) -> int:
        filters = [*self._mine(), Notification.read_at.is_(None)]
        if data.category is not None:
            filters.append(Notification.category == data.category)
        if data.before is not None:
            filters.append(Notification.created_at <= data.before)
        result = await self._session.execute(
            update(Notification)
            .where(*filters)
            .values(read_at=datetime.now(UTC))
            .execution_options(synchronize_session=False)
        )
        await commit_session(self._session)
        return int(getattr(result, "rowcount", 0) or 0)

    # -- preferences ---------------------------------------------------------------

    async def preferences(self) -> PreferencesRead:
        directory = await Directory.load(self._session, self._organization_id)
        me = directory.find(self._user_id)
        found = []
        for category in self._categories if me is not None else []:
            assert me is not None
            choice = directory.choice(me, category)
            found.append(
                PreferenceRead(
                    category=category,
                    in_app=choice.in_app,
                    in_app_min_severity=choice.in_app_min_severity,
                    email=choice.email,
                    email_min_severity=choice.email_min_severity,
                    customized=choice.customized,
                )
            )
        return PreferencesRead(
            email_available=self._settings.email_provider != "disabled", preferences=found
        )

    async def update_preferences(self, data: PreferencesUpdate) -> PreferencesRead:
        hidden = [
            item.category for item in data.preferences if item.category not in self._categories
        ]
        if hidden:
            raise AuthorizationError(f"Your role may not read {hidden[0].value} notifications.")
        for item in data.preferences:
            values = {
                "in_app": item.in_app,
                "in_app_min_severity": item.in_app_min_severity,
                "email": item.email,
                "email_min_severity": item.email_min_severity,
            }
            await self._session.execute(
                pg_insert(NotificationPreference)
                .values(
                    id=uuid4(),
                    organization_id=self._organization_id,
                    user_id=self._user_id,
                    category=item.category,
                    **values,
                )
                .on_conflict_do_update(
                    constraint="uq_notification_preferences_choice",
                    set_={**values, "updated_at": func.now()},
                )
            )
        await commit_session(self._session)
        return await self.preferences()

    async def reset_preferences(self) -> PreferencesRead:
        """Back to the defaults of the member's role."""
        await self._session.execute(
            delete(NotificationPreference)
            .where(
                NotificationPreference.organization_id == self._organization_id,
                NotificationPreference.user_id == self._user_id,
            )
            .execution_options(synchronize_session=False)
        )
        await commit_session(self._session)
        return await self.preferences()
