"""Pending events to notifications.

Each event is processed in a savepoint of the batch's transaction, and the
event is marked done in the same transaction that creates its notifications and
deliveries: a crash leaves both undone and another worker starts over. Rows are
claimed with ``SKIP LOCKED``, so several workers share the queue.

Trust: an event row is not believed about ownership. Its organization must be
the owner of *every* vehicle, shipment, driver, device and maintenance record it
names; otherwise it is refused, whoever wrote it.
"""

from __future__ import annotations

import logging
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta, tzinfo
from typing import Any
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import insert, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.context import bind_log_context, correlation_scope
from app.models.driver import Driver
from app.models.enums import NotificationChannel
from app.models.fleet import Device, MaintenanceRecord
from app.models.geofence import Geofence
from app.models.intelligence import IntelligenceEvent
from app.models.notification import Notification, NotificationDelivery
from app.models.organization import Organization
from app.models.shipment import Shipment
from app.models.vehicle import Vehicle
from app.observability.metrics import (
    NOTIFICATION_EVENTS,
    NOTIFICATIONS_CREATED,
)
from app.security.tenancy import tenant_scope
from app.services.intelligence.events import NOTIFIABLE, EventType
from app.services.notifications.catalog import Names, payload_id, render, state_group
from app.services.notifications.recipients import Directory
from app.services.organizations import settings_of

logger = logging.getLogger(__name__)

#: A flapping condition is announced again only after it was quiet this long.
REPEAT_SILENCE = timedelta(minutes=30)


class EventRefusedError(Exception):
    """The event can never become a notification. ``reason`` is a metric label."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(slots=True)
class DispatchResult:
    events: int = 0
    notifications: int = 0
    deliveries: int = 0
    outcomes: Counter[str] = field(default_factory=Counter)


def connection_failed(exc: BaseException) -> bool:
    """Whether the database, not the row being processed, is the problem."""
    return isinstance(exc, (OperationalError, InterfaceError, OSError, TimeoutError)) or (
        isinstance(exc, DBAPIError) and exc.connection_invalidated
    )


class NotificationDispatcher:
    def __init__(
        self, session_factory: async_sessionmaker[AsyncSession], settings: Settings
    ) -> None:
        self._session_factory = session_factory
        self._batch_size = settings.notification_batch_size
        self._max_attempts = settings.notification_event_max_attempts
        self._max_age = timedelta(hours=settings.notification_max_age_hours)
        self._email = settings.email_provider != "disabled"

    async def run_batch(self) -> DispatchResult:
        """Process one batch; ``events`` below the batch size means the queue is empty."""
        result = DispatchResult()
        created: Counter[tuple[str, str]] = Counter()
        async with self._session_factory() as session:
            events = list(
                await session.scalars(
                    select(IntelligenceEvent)
                    .where(
                        IntelligenceEvent.notification_pending,
                        IntelligenceEvent.notification_attempts < self._max_attempts,
                    )
                    # New events first: one that keeps failing delays nobody.
                    .order_by(IntelligenceEvent.notification_attempts, IntelligenceEvent.created_at)
                    .limit(self._batch_size)
                    .with_for_update(skip_locked=True)
                )
            )
            directories: dict[UUID, Directory] = {}
            for event in events:
                result.outcomes[
                    await self._handle(session, event, directories, result, created)
                ] += 1
            await session.commit()
        result.events = len(events)
        # Only what was committed is counted.
        for outcome, count in result.outcomes.items():
            NOTIFICATION_EVENTS.labels(outcome).inc(count)
        for (category, severity), count in created.items():
            NOTIFICATIONS_CREATED.labels(category, severity).inc(count)
        return result

    async def _handle(
        self,
        session: AsyncSession,
        event: IntelligenceEvent,
        directories: dict[UUID, Directory],
        result: DispatchResult,
        created: Counter[tuple[str, str]],
    ) -> str:
        event_id, attempts = event.id, event.notification_attempts + 1
        with correlation_scope(event.correlation_id):
            bind_log_context(
                event_id=event_id,
                organization_id=event.organization_id,
                vehicle_id=event.vehicle_id,
                shipment_id=event.shipment_id,
            )
            try:
                async with session.begin_nested():
                    outcome = await self._process(session, event, directories, result, created)
            except EventRefusedError as exc:
                logger.error("Notification event %s refused: %s", event_id, exc.reason)
                event.notification_attempts = self._max_attempts
                return exc.reason
            except Exception as exc:
                if connection_failed(exc):
                    raise
                # The type only: a message can quote the row's values.
                logger.error(
                    "Notification event %s failed (%s), attempt %d of %d",
                    event_id,
                    type(exc).__name__,
                    attempts,
                    self._max_attempts,
                )
                # With all attempts used it stays, set aside: requeue_failed_events.
                event.notification_attempts = attempts
                return "retry" if attempts < self._max_attempts else "dead"
            event.notification_pending = False
            return outcome

    async def _process(
        self,
        session: AsyncSession,
        event: IntelligenceEvent,
        directories: dict[UUID, Directory],
        result: DispatchResult,
        created: Counter[tuple[str, str]],
    ) -> str:
        try:
            event_type = EventType(event.event_type)
        except ValueError:
            event_type = None  # written by a newer version
        if event_type is None or event_type not in NOTIFIABLE:
            return "ignored"
        now = datetime.now(UTC)
        if event.occurred_at < now - self._max_age:
            return "stale"
        organization_id = event.organization_id
        if organization_id is None:
            raise EventRefusedError("no_owner")
        with tenant_scope(organization_id):
            if (
                event.vehicle_id is None
                and event.shipment_id is None
                and (payload_id(event.payload, "driver_id") is None)
            ):
                return "subject_deleted"
            names = await self._names(session, event, organization_id)
            content = render(event_type, event.payload, names)
            if content is None:
                return "not_notable"
            if await self._already_told(session, event, event_type, names):
                return "repeated"
            if organization_id not in directories:
                directories[organization_id] = await Directory.load(session, organization_id)
            recipients = directories[organization_id].recipients(content.category, content.severity)
            if not recipients:
                return "no_recipient"
            subject = {
                key: str(value)
                for key, value in (
                    ("shipment_id", event.shipment_id),
                    ("vehicle_id", event.vehicle_id),
                    ("driver_id", payload_id(event.payload, "driver_id")),
                    ("device_id", payload_id(event.payload, "device_id")),
                    ("maintenance_id", payload_id(event.payload, "maintenance_id")),
                    ("geofence_id", await self._geofence(session, event, organization_id)),
                )
                if value is not None
            }
            rows = [
                {
                    "id": uuid4(),
                    "organization_id": organization_id,
                    "user_id": candidate.user_id,
                    "event_id": event.id,
                    "event_type": event_type.value,
                    "category": content.category,
                    "severity": content.severity,
                    "title": content.title,
                    "body": content.body,
                    "subject": subject,
                    "in_app": in_app,
                    "correlation_id": event.correlation_id,
                    "occurred_at": event.occurred_at,
                }
                # An e-mail-only recipient gets nothing while e-mail is off.
                for candidate, in_app, email in recipients
                if in_app or (email and self._email)
            ]
            if not rows:
                return "no_recipient"
            inserted = set(
                await session.scalars(
                    pg_insert(Notification)
                    .on_conflict_do_nothing(constraint="uq_notifications_event_recipient")
                    .returning(Notification.id),
                    rows,
                )
            )
            by_email = {candidate.user_id for candidate, _, email in recipients if email}
            deliveries = [
                {
                    "id": uuid4(),
                    "organization_id": organization_id,
                    "notification_id": row["id"],
                    "channel": NotificationChannel.EMAIL,
                }
                for row in rows
                if self._email and row["id"] in inserted and row["user_id"] in by_email
            ]
            if deliveries:
                await session.execute(insert(NotificationDelivery), deliveries)
        result.notifications += len(inserted)
        result.deliveries += len(deliveries)
        created[(content.category.value, content.severity.value)] += len(inserted)
        return "notified" if inserted else "duplicate"

    async def _names(
        self, session: AsyncSession, event: IntelligenceEvent, organization_id: UUID
    ) -> Names:
        """Names of everything the event is about; refuses another tenant's rows."""

        async def own(model: Any, identifier: UUID | None, *columns: Any) -> Any:
            if identifier is None:
                return None
            # Core columns with an explicit owner: "not ours" and "deleted" are
            # the same answer, and neither can be announced.
            table = model.__table__.c
            row = (
                await session.execute(
                    select(*(table[column] for column in columns)).where(
                        table.id == identifier, table.organization_id == organization_id
                    )
                )
            ).first()
            if row is None:
                raise EventRefusedError("ownership_mismatch")
            return row

        vehicle = await own(Vehicle, event.vehicle_id, "registration_number")
        shipment = await own(Shipment, event.shipment_id, "reference")
        driver = await own(Driver, payload_id(event.payload, "driver_id"), "full_name")
        device = await own(Device, payload_id(event.payload, "device_id"), "label", "serial_number")
        maintenance = await own(
            MaintenanceRecord, payload_id(event.payload, "maintenance_id"), "title"
        )
        organization = await session.get(Organization, organization_id)
        if organization is None:
            raise EventRefusedError("no_owner")
        try:
            timezone: tzinfo = ZoneInfo(settings_of(organization).timezone)
        except (KeyError, ValueError, OSError):
            timezone = UTC  # unknown zone, or a host without a zone database
        defaults = Names(timezone)
        return Names(
            timezone,
            vehicle=vehicle[0] if vehicle else defaults.vehicle,
            shipment=shipment[0] if shipment else defaults.shipment,
            driver=driver[0] if driver else defaults.driver,
            device=(device[0] or device[1]) if device else defaults.device,
            maintenance=maintenance[0] if maintenance else defaults.maintenance,
        )

    async def _geofence(
        self, session: AsyncSession, event: IntelligenceEvent, organization_id: UUID
    ) -> UUID | None:
        """The crossed geofence, unless it was deleted: its name is in the event."""
        identifier = payload_id(event.payload, "geofence_id")
        if identifier is None:
            return None
        table = Geofence.__table__.c
        return await session.scalar(
            select(table.id).where(table.id == identifier, table.organization_id == organization_id)
        )

    async def _already_told(
        self, session: AsyncSession, event: IntelligenceEvent, event_type: EventType, names: Names
    ) -> bool:
        """Whether the last notable change of this state said the same thing recently."""
        group = state_group(event_type)
        if not group:
            return False
        about = (
            IntelligenceEvent.shipment_id == event.shipment_id
            if event.shipment_id is not None
            else IntelligenceEvent.vehicle_id == event.vehicle_id
        )
        earlier = await session.scalars(
            select(IntelligenceEvent)
            .where(
                about,
                IntelligenceEvent.event_type.in_([item.value for item in group]),
                IntelligenceEvent.occurred_at <= event.occurred_at,
                IntelligenceEvent.occurred_at > event.occurred_at - REPEAT_SILENCE,
                IntelligenceEvent.id != event.id,
            )
            .order_by(IntelligenceEvent.occurred_at.desc(), IntelligenceEvent.created_at.desc())
            .limit(20)
        )
        for previous in earlier:
            if render(EventType(previous.event_type), previous.payload, names) is not None:
                return previous.event_type == event_type.value
        return False


async def requeue_failed_events(
    session_factory: async_sessionmaker[AsyncSession], settings: Settings
) -> int:
    """Queue events that were set aside again (after the cause was fixed)."""
    async with session_factory() as session:
        result = await session.execute(
            update(IntelligenceEvent)
            .where(
                IntelligenceEvent.notification_pending,
                IntelligenceEvent.notification_attempts >= settings.notification_event_max_attempts,
            )
            .values(notification_attempts=0)
            .execution_options(synchronize_session=False)
        )
        await session.commit()
    return int(getattr(result, "rowcount", 0) or 0)
