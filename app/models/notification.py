"""In-app notifications, their asynchronous deliveries and user preferences.

``intelligence_events`` is the source (a transactional outbox: rows are written
with the change they describe). The notification worker turns one event into at
most one :class:`Notification` per recipient, and at most one
:class:`NotificationDelivery` per notification and channel, in one transaction.

All three tables are tenant scoped, and a delivery can only reference a
notification of its own organization (composite foreign key).
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.infrastructure.database import Base
from app.models.enum_column import enum_column
from app.models.enums import (
    AlertSeverity,
    DeliveryStatus,
    NotificationCategory,
    NotificationChannel,
)
from app.models.tenant import TenantScoped


def _id() -> Mapped[uuid.UUID]:
    return mapped_column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)


def _created_at() -> Mapped[datetime]:
    return mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class Notification(TenantScoped, Base):
    """One thing one member should know about."""

    __tablename__ = "notifications"
    __table_args__ = (
        UniqueConstraint("event_id", "user_id", name="uq_notifications_event_recipient"),
        UniqueConstraint("organization_id", "id", name="uq_notifications_org_id"),
        # The inbox, newest first, and the unread badge.
        Index("ix_notifications_inbox", "organization_id", "user_id", "created_at"),
        Index(
            "ix_notifications_unread",
            "organization_id",
            "user_id",
            postgresql_where=text("read_at IS NULL AND in_app"),
        ),
        Index("ix_notifications_created_at", "created_at", "id"),
        Index("ix_notifications_user_id", "user_id"),
    )

    id: Mapped[uuid.UUID] = _id()
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    #: The source event. No foreign key: the outbox may be pruned first.
    event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    event_type: Mapped[str] = mapped_column(String(40), nullable=False)
    category: Mapped[NotificationCategory] = mapped_column(
        enum_column(NotificationCategory, "notification_category"), nullable=False
    )
    severity: Mapped[AlertSeverity] = mapped_column(
        enum_column(AlertSeverity, "notification_severity"), nullable=False
    )
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    body: Mapped[str] = mapped_column(String(1000), nullable=False)
    #: Identifiers of what it is about, for links: ``{"shipment_id": ...}``.
    subject: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    #: False when the recipient wants this category by e-mail only.
    in_app: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    correlation_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = _created_at()
    read_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)


class NotificationDelivery(TenantScoped, Base):
    """One message on one asynchronous channel, retried until it is settled.

    It never stores an address: a member's is read when sending (so a changed
    or deactivated account is respected), an invitee's is on the invitation.
    ``attempts`` is also the fencing token: a worker that lost its lease cannot
    settle the delivery another worker has taken over.
    """

    __tablename__ = "notification_deliveries"
    __table_args__ = (
        ForeignKeyConstraint(
            ["organization_id", "notification_id"],
            ["notifications.organization_id", "notifications.id"],
            name="fk_notification_deliveries_org_notification",
            ondelete="CASCADE",
        ),
        UniqueConstraint("notification_id", "channel", name="uq_notification_deliveries_channel"),
        CheckConstraint("(notification_id IS NULL) <> (invitation_id IS NULL)", name="one_subject"),
        CheckConstraint(
            "(status = 'sending') = (locked_by IS NOT NULL AND lease_expires_at IS NOT NULL)",
            name="sending_has_lease",
        ),
        CheckConstraint("(status = 'accepted') = (accepted_at IS NOT NULL)", name="accepted_time"),
        # What a worker may claim: due messages and expired leases.
        Index(
            "ix_notification_deliveries_due",
            "next_attempt_at",
            postgresql_where=text("status IN ('pending', 'sending')"),
        ),
        Index(
            "ix_notification_deliveries_failed",
            "organization_id",
            "created_at",
            postgresql_where=text("status IN ('failed', 'dead')"),
        ),
        Index("ix_notification_deliveries_org_created_at", "organization_id", "created_at"),
        Index("ix_notification_deliveries_invitation_id", "invitation_id"),
    )

    id: Mapped[uuid.UUID] = _id()
    notification_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), nullable=True)
    invitation_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey(
            "organization_invitations.id",
            name="fk_notification_deliveries_invitation",
            ondelete="CASCADE",
        ),
        nullable=True,
    )
    channel: Mapped[NotificationChannel] = mapped_column(
        enum_column(NotificationChannel, "notification_channel"), nullable=False
    )
    status: Mapped[DeliveryStatus] = mapped_column(
        enum_column(DeliveryStatus, "delivery_status"),
        nullable=False,
        default=DeliveryStatus.PENDING,
        server_default=DeliveryStatus.PENDING.value,
    )
    attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    #: A short code (``recipient_refused``, ``preference_disabled``), never
    #: provider text, which can contain addresses.
    last_error: Mapped[str | None] = mapped_column(String(64), nullable=True)
    provider: Mapped[str | None] = mapped_column(String(32), nullable=True)
    accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = _created_at()
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class NotificationPreference(TenantScoped, Base):
    """One member's choice for one category in one organization.

    No row means the defaults, which depend on the member's role.
    """

    __tablename__ = "notification_preferences"
    __table_args__ = (
        UniqueConstraint(
            "organization_id", "user_id", "category", name="uq_notification_preferences_choice"
        ),
        Index("ix_notification_preferences_user_id", "user_id"),
    )

    id: Mapped[uuid.UUID] = _id()
    user_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("users.id", ondelete="CASCADE"), nullable=False
    )
    category: Mapped[NotificationCategory] = mapped_column(
        enum_column(NotificationCategory, "preference_category"), nullable=False
    )
    in_app: Mapped[bool] = mapped_column(Boolean, nullable=False)
    in_app_min_severity: Mapped[AlertSeverity] = mapped_column(
        enum_column(AlertSeverity, "preference_in_app_severity"), nullable=False
    )
    email: Mapped[bool] = mapped_column(Boolean, nullable=False)
    email_min_severity: Mapped[AlertSeverity] = mapped_column(
        enum_column(AlertSeverity, "preference_email_severity"), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
