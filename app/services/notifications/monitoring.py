"""Queue gauges of the notification pipeline, read from PostgreSQL."""

from datetime import UTC, datetime

from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.models.enums import DeliveryStatus
from app.models.intelligence import IntelligenceEvent
from app.models.notification import NotificationDelivery
from app.observability.metrics import NOTIFICATION_OLDEST_SECONDS, NOTIFICATION_QUEUE


async def publish_queue_metrics(
    session_factory: async_sessionmaker[AsyncSession], settings: Settings
) -> None:
    """Both queries read partial indexes that hold open and failed work only."""
    now = datetime.now(UTC)
    dead = IntelligenceEvent.notification_attempts >= settings.notification_event_max_attempts
    async with session_factory() as session:
        pending, set_aside, oldest_event = (
            await session.execute(
                select(
                    func.count().filter(~dead),
                    func.count().filter(dead),
                    func.min(case((~dead, IntelligenceEvent.created_at))),
                ).where(IntelligenceEvent.notification_pending)
            )
        ).one()
        states = {
            status: (count, oldest)
            for status, count, oldest in (
                await session.execute(
                    select(
                        NotificationDelivery.status,
                        func.count(),
                        # A message waiting for its next attempt is not overdue.
                        func.min(NotificationDelivery.next_attempt_at),
                    )
                    .where(
                        NotificationDelivery.status.in_(
                            (
                                DeliveryStatus.PENDING,
                                DeliveryStatus.SENDING,
                                DeliveryStatus.FAILED,
                                DeliveryStatus.DEAD,
                            )
                        )
                    )
                    .group_by(NotificationDelivery.status)
                )
            )
        }
    NOTIFICATION_QUEUE.labels("event", "pending").set(pending)
    NOTIFICATION_QUEUE.labels("event", "dead").set(set_aside)
    NOTIFICATION_OLDEST_SECONDS.labels("event").set(_age(oldest_event, now))
    for status in (
        DeliveryStatus.PENDING,
        DeliveryStatus.SENDING,
        DeliveryStatus.FAILED,
        DeliveryStatus.DEAD,
    ):
        count, _ = states.get(status, (0, None))
        NOTIFICATION_QUEUE.labels("delivery", status.value).set(count)
    _, due = states.get(DeliveryStatus.PENDING, (0, None))
    NOTIFICATION_OLDEST_SECONDS.labels("delivery").set(_age(due, now))


def _age(since: datetime | None, now: datetime) -> float:
    return 0.0 if since is None else max(0.0, (now - since).total_seconds())
