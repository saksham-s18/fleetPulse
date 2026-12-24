"""Notification, preference and delivery schemas."""

from datetime import datetime
from typing import Any, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.models.enums import (
    AlertSeverity,
    DeliveryStatus,
    NotificationCategory,
    NotificationChannel,
)
from app.schemas.common import RequestModel


class NotificationRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    event_type: str
    category: NotificationCategory
    severity: AlertSeverity
    title: str
    body: str
    subject: dict[str, Any] = Field(
        description="Identifiers of what it is about, such as `shipment_id` and `vehicle_id`."
    )
    occurred_at: datetime
    created_at: datetime
    read_at: datetime | None


class UnreadCount(BaseModel):
    unread: int = Field(ge=0)
    by_severity: dict[AlertSeverity, int]


class MarkAllRead(RequestModel):
    category: NotificationCategory | None = None
    before: datetime | None = Field(
        default=None,
        description="Only notifications created up to this moment, for example the newest one "
        "the reader has seen. Must include a UTC offset.",
    )

    @model_validator(mode="after")
    def _aware(self) -> Self:
        if self.before is not None and self.before.tzinfo is None:
            raise ValueError("before must include a UTC offset")
        return self


class MarkedRead(BaseModel):
    updated: int = Field(ge=0)


class PreferenceUpdate(RequestModel):
    """What to receive of one category."""

    category: NotificationCategory
    in_app: bool = True
    in_app_min_severity: AlertSeverity = AlertSeverity.INFO
    email: bool
    email_min_severity: AlertSeverity = AlertSeverity.CRITICAL


class PreferenceRead(BaseModel):
    category: NotificationCategory
    in_app: bool
    in_app_min_severity: AlertSeverity
    email: bool
    email_min_severity: AlertSeverity
    customized: bool = Field(description="`false`: the default for your role.")


class PreferencesUpdate(RequestModel):
    """Categories that are not listed keep their current choice."""

    preferences: list[PreferenceUpdate] = Field(min_length=1, max_length=len(NotificationCategory))

    @model_validator(mode="after")
    def _distinct(self) -> Self:
        categories = [item.category for item in self.preferences]
        if len(set(categories)) != len(categories):
            raise ValueError("each category may be listed once")
        return self


class PreferencesRead(BaseModel):
    email_available: bool = Field(
        description="`false`: this deployment sends no e-mail, whatever is chosen here."
    )
    preferences: list[PreferenceRead]


class DeliveryRead(BaseModel):
    """One queued e-mail. The recipient's address is not included."""

    id: UUID
    notification_id: UUID | None
    invitation_id: UUID | None
    recipient_user_id: UUID | None
    event_type: str | None
    channel: NotificationChannel
    status: DeliveryStatus = Field(
        description="`accepted`: the provider took the message. That is not proof that it "
        "reached the recipient."
    )
    attempts: int
    last_error: str | None
    provider: str | None
    next_attempt_at: datetime | None
    accepted_at: datetime | None
    created_at: datetime
