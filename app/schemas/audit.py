"""Read model for durable audit events."""

from typing import Any, Self
from uuid import UUID

from pydantic import AwareDatetime

from app.models.user import AuditEvent
from app.schemas.common import RequestModel


class AuditEventRead(RequestModel):
    id: UUID
    occurred_at: AwareDatetime
    organization_id: UUID | None = None
    actor_user_id: UUID | None
    actor_label: str | None
    action: str
    resource_type: str
    resource_id: str | None
    outcome: str
    correlation_id: str | None
    details: dict[str, Any]

    @classmethod
    def from_event(cls, event: AuditEvent) -> Self:
        return cls(
            id=event.id,
            occurred_at=event.occurred_at,
            organization_id=event.organization_id,
            actor_user_id=event.actor_user_id,
            actor_label=event.actor_label,
            action=event.action,
            resource_type=event.resource_type,
            resource_id=event.resource_id,
            outcome=event.outcome,
            correlation_id=event.correlation_id,
            details=event.details,
        )
