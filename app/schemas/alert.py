"""Alert request and response schemas."""

from datetime import datetime
from typing import Any, Self
from uuid import UUID

from pydantic import BaseModel, Field

from app.models.alert import Alert, AlertTransition
from app.models.enums import AlertSeverity, AlertStatus, AlertType
from app.schemas.common import RequestModel

DEFAULT_ACTOR = "api"


class AlertAction(RequestModel):
    """Body of the acknowledge and resolve actions.

    ``actor`` is a legacy free-text label kept for clients that predate
    authentication. When the request is authenticated, the verified identity is
    recorded instead and takes precedence over this value.
    """

    actor: str = Field(default=DEFAULT_ACTOR, min_length=1, max_length=100)
    note: str | None = Field(default=None, max_length=500)


class AlertTransitionRead(BaseModel):
    from_status: AlertStatus | None
    to_status: AlertStatus
    actor: str
    actor_user_id: UUID | None
    note: str | None
    created_at: datetime

    @classmethod
    def from_transition(cls, transition: AlertTransition) -> Self:
        return cls(
            from_status=transition.from_status,
            to_status=transition.to_status,
            actor=transition.actor,
            actor_user_id=transition.actor_user_id,
            note=transition.note,
            created_at=transition.created_at,
        )


class AlertRead(BaseModel):
    id: UUID
    type: AlertType
    severity: AlertSeverity
    status: AlertStatus
    vehicle_id: UUID
    shipment_id: UUID | None
    geofence_id: UUID | None
    event_id: UUID | None
    title: str
    message: str
    details: dict[str, Any]
    occurred_at: datetime
    created_at: datetime
    updated_at: datetime
    acknowledged_at: datetime | None
    acknowledged_by: str | None
    resolved_at: datetime | None
    resolved_by: str | None
    resolution_note: str | None

    @classmethod
    def from_alert(cls, alert: Alert) -> Self:
        return cls(
            id=alert.id,
            type=alert.type,
            severity=alert.severity,
            status=alert.status,
            vehicle_id=alert.vehicle_id,
            shipment_id=alert.shipment_id,
            geofence_id=alert.geofence_id,
            event_id=alert.event_id,
            title=alert.title,
            message=alert.message,
            details=alert.details,
            occurred_at=alert.occurred_at,
            created_at=alert.created_at,
            updated_at=alert.updated_at,
            acknowledged_at=alert.acknowledged_at,
            acknowledged_by=alert.acknowledged_by,
            resolved_at=alert.resolved_at,
            resolved_by=alert.resolved_by,
            resolution_note=alert.resolution_note,
        )


class AlertDetail(AlertRead):
    """An alert together with its complete status history (oldest first)."""

    history: list[AlertTransitionRead]
