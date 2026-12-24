"""E-mail deliveries as an organization's administrators see them."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import ColumnElement, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.exceptions import ConflictError, NotFoundError, RateLimitedError
from app.models.enums import DeliveryStatus, NotificationChannel
from app.models.notification import Notification, NotificationDelivery
from app.models.organization import OrganizationInvitation
from app.schemas.common import Page
from app.schemas.notification import DeliveryRead
from app.services.audit import AuditAction, AuditService
from app.services.pagination import build_page
from app.services.transactions import commit_session

RETRYABLE = frozenset({DeliveryStatus.FAILED, DeliveryStatus.DEAD})


def _read(delivery: NotificationDelivery, notification: Notification | None) -> DeliveryRead:
    return DeliveryRead(
        id=delivery.id,
        notification_id=delivery.notification_id,
        invitation_id=delivery.invitation_id,
        recipient_user_id=notification.user_id if notification else None,
        event_type=notification.event_type if notification else None,
        channel=delivery.channel,
        status=delivery.status,
        attempts=delivery.attempts,
        last_error=delivery.last_error,
        provider=delivery.provider,
        next_attempt_at=(
            delivery.next_attempt_at if delivery.status is DeliveryStatus.PENDING else None
        ),
        accepted_at=delivery.accepted_at,
        created_at=delivery.created_at,
    )


class DeliveryAdministration:
    """Relies on the session's tenant filter: every caller acts in one organization."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._audit = AuditService(session)

    async def list(
        self, *, page: int, page_size: int, status: DeliveryStatus | None = None
    ) -> Page[DeliveryRead]:
        filters: list[ColumnElement[bool]] = []
        if status is not None:
            filters.append(NotificationDelivery.status == status)
        total = await self._session.scalar(
            select(func.count()).select_from(NotificationDelivery).where(*filters)
        )
        rows = await self._session.execute(
            select(NotificationDelivery, Notification)
            .join(
                Notification, Notification.id == NotificationDelivery.notification_id, isouter=True
            )
            .where(*filters)
            .order_by(NotificationDelivery.created_at.desc(), NotificationDelivery.id)
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
        return build_page([_read(*row) for row in rows], int(total or 0), page, page_size)

    async def retry(self, delivery_id: UUID) -> DeliveryRead:
        """Queue a failed message again, with all its attempts.

        Whether it may still be sent (age, membership, preference, invitation)
        is decided by the worker when it sends.
        """
        delivery = await self._session.scalar(
            select(NotificationDelivery)
            .where(NotificationDelivery.id == delivery_id)
            .with_for_update()
        )
        if delivery is None:
            raise NotFoundError("Delivery not found.")
        if delivery.status not in RETRYABLE:
            raise ConflictError(f"The delivery is {delivery.status.value}; only failed ones retry.")
        self._audit.record(
            AuditAction.NOTIFICATION_DELIVERY_RETRY,
            resource_type="notification_delivery",
            resource_id=delivery.id,
            details={"previous_status": delivery.status.value, "last_error": delivery.last_error},
        )
        delivery.status = DeliveryStatus.PENDING
        delivery.attempts = 0
        delivery.next_attempt_at = datetime.now(UTC)
        notification = (
            await self._session.get(Notification, delivery.notification_id)
            if delivery.notification_id is not None
            else None
        )
        queued = _read(delivery, notification)
        await commit_session(self._session)
        return queued


async def queue_invitation_email(
    session: AsyncSession, settings: Settings, invitation: OrganizationInvitation
) -> None:
    """Queue the invitation's e-mail in the caller's transaction.

    The caller holds the organization's lock, so the daily limit is exact. It
    keeps an organization from using FleetPulse to mail strangers.
    """
    if settings.email_provider == "disabled":
        raise ConflictError(
            "This deployment sends no e-mail. Create the invitation without send_email and "
            "deliver its token yourself."
        )
    recent = await session.scalar(
        select(func.count())
        .select_from(NotificationDelivery)
        .where(
            NotificationDelivery.organization_id == invitation.organization_id,
            NotificationDelivery.invitation_id.is_not(None),
            NotificationDelivery.created_at > datetime.now(UTC) - timedelta(days=1),
        )
    )
    if (recent or 0) >= settings.email_max_invitations_per_day:
        raise RateLimitedError(
            "This organization has e-mailed too many invitations today.", retry_after=3600
        )
    # A message for the replaced token would only confuse the invitee.
    await session.execute(
        update(NotificationDelivery)
        .where(
            NotificationDelivery.organization_id == invitation.organization_id,
            NotificationDelivery.invitation_id == invitation.id,
            NotificationDelivery.status == DeliveryStatus.PENDING,
        )
        .values(status=DeliveryStatus.SUPPRESSED, last_error="replaced")
        .execution_options(synchronize_session=False)
    )
    session.add(
        NotificationDelivery(
            id=uuid4(),
            organization_id=invitation.organization_id,
            invitation_id=invitation.id,
            channel=NotificationChannel.EMAIL,
            status=DeliveryStatus.PENDING,
        )
    )
