"""Durable audit events for security-sensitive and operational mutations.

Audit rows are written through the caller's session and therefore commit in
the same transaction as the business mutation where one exists. Metadata is
sanitised recursively against a deny-list of credential-bearing keys and is
truncated to a small size, so callers cannot accidentally persist passwords,
tokens, hashes or raw request bodies.
"""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context import get_correlation_id
from app.models.user import AuditEvent
from app.repositories.audit import AuditRepository
from app.schemas.audit import AuditEventRead
from app.schemas.common import Page
from app.security.context import current_actor_label, current_actor_user_id
from app.services.pagination import build_page

_FORBIDDEN_KEY_PARTS = (
    "password",
    "passwd",
    "token",
    "secret",
    "hash",
    "authorization",
    "credential",
    "refresh",
    "access_token",
    "api_key",
)
_MAX_DETAIL_STRING = 300
_MAX_DETAIL_ITEMS = 50


class AuditAction:
    """Stable action names; low-cardinality values suitable for metrics too."""

    LOGIN = "auth.login"
    LOGIN_FAILED = "auth.login_failed"
    REFRESH = "auth.refresh"
    REFRESH_FAILED = "auth.refresh_failed"
    LOGOUT = "auth.logout"
    USER_CREATE = "user.create"
    USER_UPDATE = "user.update"
    USER_DEACTIVATE = "user.deactivate"
    VEHICLE_CREATE = "vehicle.create"
    VEHICLE_UPDATE = "vehicle.update"
    VEHICLE_STATUS = "vehicle.status"
    DRIVER_CREATE = "driver.create"
    DRIVER_UPDATE = "driver.update"
    DRIVER_STATUS = "driver.status"
    SHIPMENT_CREATE = "shipment.create"
    SHIPMENT_UPDATE = "shipment.update"
    SHIPMENT_STATUS = "shipment.status"
    ASSIGNMENT_CREATE = "assignment.create"
    ASSIGNMENT_END = "assignment.end"
    GEOFENCE_CREATE = "geofence.create"
    GEOFENCE_UPDATE = "geofence.update"
    GEOFENCE_ACTIVATE = "geofence.activate"
    GEOFENCE_DEACTIVATE = "geofence.deactivate"
    GEOFENCE_DELETE = "geofence.delete"
    ROUTE_CREATE = "route.create"
    ROUTE_UPDATE = "route.update"
    ROUTE_REVISE = "route.revise"
    SHIPMENT_ROUTE_ASSIGN = "shipment.route_assign"
    SHIPMENT_ROUTE_UNASSIGN = "shipment.route_unassign"
    ALERT_ACKNOWLEDGE = "alert.acknowledge"
    ALERT_RESOLVE = "alert.resolve"
    REPLAY_CREATE = "replay.create"
    REPLAY_CANCEL = "replay.cancel"
    DLQ_PAYLOAD_INSPECT = "dlq.payload_inspect"
    DLQ_REPLAY_REQUEST = "dlq.replay_request"
    DLQ_REPLAY_DRY_RUN = "dlq.replay_dry_run"
    DLQ_REPLAY_CANCEL = "dlq.replay_cancel"
    DLQ_REPLAY_PUBLISHED = "dlq.replay_published"
    DLQ_MESSAGE_DISCARD = "dlq.message_discard"
    DLQ_REPLAY_COMPLETED = "dlq.replay_completed"
    DLQ_REPLAY_FAILED = "dlq.replay_failed"
    RETENTION_PREVIEW = "retention.preview"
    RETENTION_RUN_REQUEST = "retention.run_request"
    RETENTION_RUN_CANCEL = "retention.run_cancel"
    RETENTION_RUN_STARTED = "retention.run_started"
    RETENTION_RUN_COMPLETED = "retention.run_completed"
    RETENTION_RUN_FAILED = "retention.run_failed"
    TELEMETRY_REMEDIATION_STARTED = "telemetry_remediation.started"
    TELEMETRY_REMEDIATION_COMPLETED = "telemetry_remediation.completed"
    TELEMETRY_REMEDIATION_FAILED = "telemetry_remediation.failed"
    TELEMETRY_CONSTRAINT_VALIDATED = "telemetry_remediation.constraint_validated"
    AUTHZ_DENIED = "authz.denied"
    DEVICE_CREDENTIAL_ISSUE = "device_credential.issue"
    DEVICE_CREDENTIAL_ROTATE = "device_credential.rotate"
    DEVICE_CREDENTIAL_REVOKE = "device_credential.revoke"
    DEVICE_AUTH_FAILED = "device.auth_failed"
    GPS_INGEST_DENIED = "gps.ingest_denied"
    GPS_INGEST_CONFLICT = "gps.ingest_conflict"


def _safe_value(value: Any, depth: int = 0) -> Any:
    if depth > 3:
        return "[truncated]"
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        return value[:_MAX_DETAIL_STRING]
    if isinstance(value, dict):
        return sanitize_details(value, depth=depth + 1)
    if isinstance(value, (list, tuple)):
        return [_safe_value(item, depth + 1) for item in value[:_MAX_DETAIL_ITEMS]]
    return str(value)[:_MAX_DETAIL_STRING]


def sanitize_details(details: dict[str, Any] | None, *, depth: int = 0) -> dict[str, Any]:
    """Return a JSON-safe copy without credential-bearing keys."""
    if not details:
        return {}
    cleaned: dict[str, Any] = {}
    for key, value in list(details.items())[:_MAX_DETAIL_ITEMS]:
        name = str(key)
        lowered = name.lower()
        if any(marker in lowered for marker in _FORBIDDEN_KEY_PARTS):
            continue
        cleaned[name] = _safe_value(value, depth)
    return cleaned


class AuditService:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._events = AuditRepository(session)

    def record(
        self,
        action: str,
        *,
        resource_type: str,
        resource_id: str | UUID | None = None,
        outcome: str = "success",
        details: dict[str, Any] | None = None,
        actor_user_id: UUID | None = None,
        actor_label: str | None = None,
    ) -> AuditEvent:
        """Add an audit event to the current transaction (no commit here)."""
        resolved_actor = actor_user_id if actor_user_id is not None else current_actor_user_id()
        resolved_label = actor_label if actor_label is not None else current_actor_label()
        event = AuditEvent(
            occurred_at=datetime.now(UTC),
            actor_user_id=resolved_actor,
            actor_label=resolved_label,
            action=action,
            resource_type=resource_type,
            resource_id=str(resource_id) if resource_id is not None else None,
            outcome=outcome,
            correlation_id=get_correlation_id(),
            details=sanitize_details(details),
        )
        self._events.add(event)
        return event

    async def list_page(self, *, offset: int, limit: int) -> tuple[list[AuditEvent], int]:
        return await self._events.list_page(offset=offset, limit=limit)

    async def page(self, *, page: int, page_size: int) -> Page[AuditEventRead]:
        events, total = await self._events.list_page(offset=(page - 1) * page_size, limit=page_size)
        return build_page(
            [AuditEventRead.from_event(event) for event in events],
            total,
            page,
            page_size,
        )
