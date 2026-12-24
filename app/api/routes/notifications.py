"""The caller's notifications and preferences, and the organization's e-mail log.

Notifications belong to one member of one organization: there is no parameter
to name another user, and another member's id answers 404. The delivery log is
for the organization's administrators and shows no addresses or contents.
"""

from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query

from app.api.dependencies import DeliveryAdministrationDep, NotificationInboxDep
from app.api.pagination import PageNumber
from app.api.security import require_permission
from app.core.exceptions import InvalidQueryError
from app.models.enums import AlertSeverity, DeliveryStatus, NotificationCategory
from app.schemas.common import Page
from app.schemas.errors import ErrorResponse
from app.schemas.notification import (
    DeliveryRead,
    MarkAllRead,
    MarkedRead,
    NotificationRead,
    PreferencesRead,
    PreferencesUpdate,
    UnreadCount,
)
from app.security.permissions import Permission

router = APIRouter(tags=["notifications"])

_READ = [Depends(require_permission(Permission.NOTIFICATION_READ))]
_ADMIN = [Depends(require_permission(Permission.ORGANIZATION_UPDATE))]
_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "Not found, or not yours."}
}
PageSize = Annotated[int, Query(ge=1, le=100)]


@router.get(
    "/notifications",
    response_model=Page[NotificationRead],
    summary="List my notifications, newest first",
    dependencies=_READ,
)
async def list_notifications(
    inbox: NotificationInboxDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
    read: Annotated[bool | None, Query(description="Only read or only unread ones.")] = None,
    severity: AlertSeverity | None = None,
    category: NotificationCategory | None = None,
    created_from: Annotated[
        datetime | None, Query(alias="from", description="Created at or after; with UTC offset.")
    ] = None,
    created_to: Annotated[
        datetime | None, Query(alias="to", description="Created before; with UTC offset.")
    ] = None,
) -> Page[NotificationRead]:
    for name, value in (("from", created_from), ("to", created_to)):
        if value is not None and value.tzinfo is None:
            raise InvalidQueryError(f"'{name}' must include a UTC offset.")
    if created_from and created_to and created_from >= created_to:
        raise InvalidQueryError("'to' must be later than 'from'.")
    return await inbox.list(
        page=page,
        page_size=page_size,
        read=read,
        severity=severity,
        category=category,
        since=created_from,
        until=created_to,
    )


@router.get(
    "/notifications/unread-count",
    response_model=UnreadCount,
    summary="Count my unread notifications",
    dependencies=_READ,
)
async def unread_count(inbox: NotificationInboxDep) -> UnreadCount:
    return await inbox.unread()


@router.post(
    "/notifications/read-all",
    response_model=MarkedRead,
    summary="Mark all my notifications as read",
    dependencies=_READ,
)
async def mark_all_read(
    inbox: NotificationInboxDep, payload: MarkAllRead | None = None
) -> MarkedRead:
    return MarkedRead(updated=await inbox.mark_all_read(payload or MarkAllRead()))


@router.get(
    "/notifications/preferences",
    response_model=PreferencesRead,
    summary="Get my notification preferences in this organization",
    dependencies=_READ,
)
async def get_preferences(inbox: NotificationInboxDep) -> PreferencesRead:
    """Without a choice of your own, your role decides: see `customized`."""
    return await inbox.preferences()


@router.put(
    "/notifications/preferences",
    response_model=PreferencesRead,
    summary="Change my notification preferences in this organization",
    dependencies=_READ,
)
async def update_preferences(
    payload: PreferencesUpdate, inbox: NotificationInboxDep
) -> PreferencesRead:
    """Applies to messages that were queued but not sent yet, too."""
    return await inbox.update_preferences(payload)


@router.delete(
    "/notifications/preferences",
    response_model=PreferencesRead,
    summary="Reset my notification preferences to the defaults of my role",
    dependencies=_READ,
)
async def reset_preferences(inbox: NotificationInboxDep) -> PreferencesRead:
    return await inbox.reset_preferences()


@router.get(
    "/notifications/{notification_id}",
    response_model=NotificationRead,
    summary="Get one of my notifications",
    dependencies=_READ,
    responses=_NOT_FOUND,
)
async def get_notification(notification_id: UUID, inbox: NotificationInboxDep) -> NotificationRead:
    return await inbox.get(notification_id)


@router.post(
    "/notifications/{notification_id}/read",
    response_model=NotificationRead,
    summary="Mark a notification as read",
    dependencies=_READ,
    responses=_NOT_FOUND,
)
async def mark_read(notification_id: UUID, inbox: NotificationInboxDep) -> NotificationRead:
    return await inbox.mark(notification_id, read=True)


@router.post(
    "/notifications/{notification_id}/unread",
    response_model=NotificationRead,
    summary="Mark a notification as unread",
    dependencies=_READ,
    responses=_NOT_FOUND,
)
async def mark_unread(notification_id: UUID, inbox: NotificationInboxDep) -> NotificationRead:
    return await inbox.mark(notification_id, read=False)


@router.get(
    "/notification-deliveries",
    response_model=Page[DeliveryRead],
    summary="List the organization's e-mail deliveries, newest first",
    dependencies=_ADMIN,
)
async def list_deliveries(
    deliveries: DeliveryAdministrationDep,
    page: PageNumber = 1,
    page_size: PageSize = 20,
    delivery_status: Annotated[DeliveryStatus | None, Query(alias="status")] = None,
) -> Page[DeliveryRead]:
    return await deliveries.list(page=page, page_size=page_size, status=delivery_status)


@router.post(
    "/notification-deliveries/{delivery_id}/retry",
    response_model=DeliveryRead,
    summary="Queue a failed e-mail again",
    dependencies=_ADMIN,
    responses={
        **_NOT_FOUND,
        409: {"model": ErrorResponse, "description": "The delivery did not fail."},
    },
)
async def retry_delivery(delivery_id: UUID, deliveries: DeliveryAdministrationDep) -> DeliveryRead:
    return await deliveries.retry(delivery_id)
