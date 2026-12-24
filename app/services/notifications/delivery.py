"""E-mail deliveries: claim, check, send, settle.

A delivery is claimed with a lease and an incremented ``attempts``, which is the
fencing token: only the claim that is still current may settle the row. Whether
the recipient may still be told is decided immediately before sending, not when
the notification was created.

``accepted`` means the provider took the message. Between that and the commit
that records it a crash is possible, and then the message is sent again (same
Message-ID): at-least-once, never silently lost.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy import ColumnElement, and_, func, or_, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, is_email_address
from app.core.context import bind_log_context, correlation_scope
from app.infrastructure.email import (
    EmailProvider,
    OutgoingEmail,
    PermanentEmailError,
    TemporaryEmailError,
)
from app.models.enums import DeliveryStatus, InvitationStatus, OrganizationStatus
from app.models.notification import Notification, NotificationDelivery
from app.models.organization import Organization, OrganizationInvitation
from app.observability.metrics import (
    NOTIFICATION_DELIVERIES,
    NOTIFICATION_DELIVERY_LATENCY,
    NOTIFICATION_SEND_SECONDS,
)
from app.security.invitation_tokens import hash_invitation_token, new_invitation_token
from app.security.tenancy import tenant_scope
from app.services.notifications.dispatcher import connection_failed
from app.services.notifications.recipients import Directory
from app.services.notifications.templates import (
    RenderedEmail,
    invitation_email,
    notification_email,
)

logger = logging.getLogger(__name__)

_CHANNEL = "email"
_pause = asyncio.sleep


@dataclass(frozen=True, slots=True)
class Claim:
    id: UUID
    organization_id: UUID
    attempts: int
    created_at: datetime


class SuppressedError(Exception):
    """The message must not be sent (any more)."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class LostClaimError(Exception):
    """Another worker took the delivery over."""


class DeliveryRunner:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        settings: Settings,
        provider: EmailProvider,
        *,
        worker_id: str,
    ) -> None:
        self._session_factory = session_factory
        self._settings = settings
        self._provider = provider
        self._worker_id = worker_id
        self._lease = timedelta(seconds=settings.email_lease_seconds)
        self._max_age = timedelta(hours=settings.notification_max_age_hours)

    async def run_batch(self) -> int:
        """Claim and settle up to ``email_concurrency`` messages at the same time."""
        claims = await self._claim()
        if claims:
            results = await asyncio.gather(
                *(self._deliver(claim) for claim in claims), return_exceptions=True
            )
            failures = [result for result in results if isinstance(result, BaseException)]
            if failures:
                # Unsettled rows come back when their lease ends.
                raise failures[0]
        return len(claims)

    async def _claim(self) -> list[Claim]:
        now = datetime.now(UTC)
        due = (
            select(NotificationDelivery.id)
            .where(
                or_(
                    and_(
                        NotificationDelivery.status == DeliveryStatus.PENDING,
                        NotificationDelivery.next_attempt_at <= now,
                    ),
                    and_(
                        NotificationDelivery.status == DeliveryStatus.SENDING,
                        NotificationDelivery.lease_expires_at < now,
                    ),
                )
            )
            .order_by(NotificationDelivery.next_attempt_at)
            .limit(self._settings.email_concurrency)
            .with_for_update(skip_locked=True)
        )
        async with self._session_factory() as session:
            rows = await session.execute(
                update(NotificationDelivery)
                .where(NotificationDelivery.id.in_(due.scalar_subquery()))
                .values(
                    status=DeliveryStatus.SENDING,
                    attempts=NotificationDelivery.attempts + 1,
                    locked_by=self._worker_id,
                    lease_expires_at=now + self._lease,
                )
                .returning(
                    NotificationDelivery.id,
                    NotificationDelivery.organization_id,
                    NotificationDelivery.attempts,
                    NotificationDelivery.created_at,
                )
                .execution_options(synchronize_session=False)
            )
            claims = [Claim(*row) for row in rows]
            await session.commit()
        return claims

    async def _deliver(self, claim: Claim) -> None:
        with correlation_scope(f"delivery:{claim.id}"), tenant_scope(claim.organization_id):
            bind_log_context(delivery_id=claim.id, organization_id=claim.organization_id)
            try:
                if claim.attempts > self._settings.email_max_attempts:
                    # Every attempt ended without a result: the message itself
                    # may be what kills the worker.
                    await self._settle(claim, DeliveryStatus.DEAD, error="worker_lost")
                    return
                message = await self._prepare(claim)
                started = time.perf_counter()
                try:
                    async with self._lease_kept(claim):
                        await self._provider.send(message)
                finally:
                    NOTIFICATION_SEND_SECONDS.labels(self._provider.name).observe(
                        time.perf_counter() - started
                    )
            except LostClaimError:
                logger.warning("Delivery was taken over by another worker")
            except SuppressedError as exc:
                await self._settle(claim, DeliveryStatus.SUPPRESSED, error=exc.reason)
            except PermanentEmailError as exc:
                await self._settle(claim, DeliveryStatus.FAILED, error=exc.code)
            except Exception as exc:
                if isinstance(exc, TemporaryEmailError):
                    code = exc.code
                elif connection_failed(exc):
                    raise  # the lease ends and the message is claimed again
                else:
                    logger.error("E-mail delivery failed (%s)", type(exc).__name__)
                    code = "internal_error"
                if claim.attempts >= self._settings.email_max_attempts:
                    await self._settle(claim, DeliveryStatus.DEAD, error=code)
                else:
                    await self._settle(
                        claim,
                        DeliveryStatus.PENDING,
                        error=code,
                        retry_in=self._backoff(claim.attempts),
                    )
            else:
                await self._settle(claim, DeliveryStatus.ACCEPTED, error=None)

    def _backoff(self, attempts: int) -> float:
        doubled = self._settings.email_retry_backoff_seconds * 2.0 ** min(attempts - 1, 30)
        # Jitter: messages that failed together must not return together.
        capped: float = min(doubled, self._settings.email_retry_backoff_max_seconds)
        return capped * random.uniform(0.75, 1.0)

    # -- before sending ----------------------------------------------------------

    async def _prepare(self, claim: Claim) -> OutgoingEmail:
        async with self._session_factory() as session:
            delivery = await session.scalar(
                select(NotificationDelivery).where(*self._current(claim)).with_for_update()
            )
            if delivery is None:
                raise LostClaimError
            organization = await session.get(Organization, claim.organization_id)
            if organization is None or organization.status is not OrganizationStatus.ACTIVE:
                raise SuppressedError("organization_inactive")
            if delivery.notification_id is not None:
                address, rendered = await self._notification(
                    session, organization, delivery.notification_id
                )
            else:
                assert delivery.invitation_id is not None  # one_subject
                address, rendered = await self._invitation(
                    session, organization, delivery.invitation_id
                )
            if not is_email_address(address):
                raise PermanentEmailError("invalid_address")
            # Before sending: the token in an invitation must already work.
            await session.commit()
        return OutgoingEmail(
            to=address,
            subject=rendered.subject,
            text=rendered.text,
            html=rendered.html,
            message_id=str(claim.id),
        )

    async def _notification(
        self, session: AsyncSession, organization: Organization, notification_id: UUID
    ) -> tuple[str, RenderedEmail]:
        now = datetime.now(UTC)
        notification = await session.get(Notification, notification_id)
        if notification is None:
            raise SuppressedError("notification_deleted")
        bind_log_context(notification_id=notification_id, user_id=notification.user_id)
        if notification.occurred_at < now - self._max_age:
            raise SuppressedError("expired")
        directory = await Directory.load(session, organization.id)
        recipient = directory.find(notification.user_id)
        if recipient is None:
            raise SuppressedError("recipient_inactive")
        if not directory.may_know(recipient, notification.category):
            raise SuppressedError("not_permitted")
        if not directory.choice(recipient, notification.category).wants_email(
            notification.severity
        ):
            raise SuppressedError("preference_disabled")
        recent = await session.scalar(
            select(func.count())
            .select_from(NotificationDelivery)
            .join(Notification, Notification.id == NotificationDelivery.notification_id)
            .where(
                Notification.user_id == notification.user_id,
                NotificationDelivery.accepted_at > now - timedelta(hours=1),
            )
        )
        if (recent or 0) >= self._settings.email_max_per_recipient_per_hour:
            # The inbox has no limit. Whoever switched it off relies on e-mail and
            # would otherwise never learn of this event.
            notification.in_app = True
            await session.commit()
            raise SuppressedError("rate_limited")
        return recipient.email, notification_email(
            organization=organization.name,
            severity=notification.severity,
            title=notification.title,
            body=notification.body,
            url=self._settings.app_public_url,
        )

    async def _invitation(
        self, session: AsyncSession, organization: Organization, invitation_id: UUID
    ) -> tuple[str, RenderedEmail]:
        invitation = await session.scalar(
            select(OrganizationInvitation)
            .where(
                OrganizationInvitation.id == invitation_id,
                OrganizationInvitation.organization_id == organization.id,
            )
            .with_for_update()
        )
        if (
            invitation is None
            or invitation.status is not InvitationStatus.PENDING
            or invitation.expires_at <= datetime.now(UTC)
        ):
            raise SuppressedError("invitation_closed")
        token = new_invitation_token()
        invitation.email_token_hash = hash_invitation_token(token)
        return invitation.email, invitation_email(
            organization=organization.name,
            role=invitation.role,
            token=token,
            valid_until=invitation.expires_at.astimezone(UTC).strftime("%d %b %Y, %H:%M UTC"),
            url=self._settings.app_public_url,
        )

    # -- while and after sending ---------------------------------------------------

    @contextlib.asynccontextmanager
    async def _lease_kept(self, claim: Claim) -> AsyncIterator[None]:
        """Extend the lease while a slow provider holds the message.

        Without this a second worker would send a message that is being sent.
        """

        async def extend() -> None:
            while True:
                await asyncio.sleep(self._lease.total_seconds() / 3)
                try:
                    async with self._session_factory() as session:
                        await session.execute(
                            update(NotificationDelivery)
                            .where(*self._current(claim))
                            .values(lease_expires_at=datetime.now(UTC) + self._lease)
                            .execution_options(synchronize_session=False)
                        )
                        await session.commit()
                except (SQLAlchemyError, OSError, TimeoutError) as exc:
                    logger.warning("Could not extend a delivery lease (%s)", type(exc).__name__)

        keeper = asyncio.create_task(extend())
        try:
            yield
        finally:
            keeper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await keeper

    def _current(self, claim: Claim) -> tuple[ColumnElement[bool], ...]:
        return (
            NotificationDelivery.id == claim.id,
            NotificationDelivery.attempts == claim.attempts,
            NotificationDelivery.status == DeliveryStatus.SENDING,
            NotificationDelivery.locked_by == self._worker_id,
        )

    async def _settle(
        self,
        claim: Claim,
        status: DeliveryStatus,
        *,
        error: str | None,
        retry_in: float | None = None,
    ) -> None:
        """Record the result, insisting for a whole lease: forgetting it means sending twice."""
        pause, waited = 0.5, 0.0
        while True:
            try:
                settled = await self._write(claim, status, error=error, retry_in=retry_in)
                break
            except (SQLAlchemyError, OSError, TimeoutError) as exc:
                if waited + pause > self._lease.total_seconds():
                    raise
                logger.warning(
                    "Could not record a delivery result (%s); trying again", type(exc).__name__
                )
                await _pause(pause)
                waited += pause
                pause = min(2 * pause, 5.0)
        if not settled:
            logger.warning("Delivery result %s discarded: the lease was lost", status.value)
            return
        outcome = "retry" if status is DeliveryStatus.PENDING else status.value
        NOTIFICATION_DELIVERIES.labels(_CHANNEL, outcome).inc()
        if status is DeliveryStatus.ACCEPTED:
            NOTIFICATION_DELIVERY_LATENCY.labels(_CHANNEL).observe(
                max(0.0, (datetime.now(UTC) - claim.created_at).total_seconds())
            )
        failed = status in (DeliveryStatus.FAILED, DeliveryStatus.DEAD)
        logger.log(
            logging.WARNING if failed else logging.INFO,
            "E-mail delivery %s%s (attempt %d)",
            outcome,
            f": {error}" if error else "",
            claim.attempts,
        )

    async def _write(
        self, claim: Claim, status: DeliveryStatus, *, error: str | None, retry_in: float | None
    ) -> bool:
        now = datetime.now(UTC)
        accepted = status is DeliveryStatus.ACCEPTED
        async with self._session_factory() as session:
            result = await session.execute(
                update(NotificationDelivery)
                .where(*self._current(claim))
                .values(
                    status=status,
                    last_error=error,
                    provider=self._provider.name,
                    accepted_at=now if accepted else None,
                    next_attempt_at=now + timedelta(seconds=retry_in or 0.0),
                    locked_by=None,
                    lease_expires_at=None,
                )
                .execution_options(synchronize_session=False)
            )
            await session.commit()
        return bool(getattr(result, "rowcount", 0))
